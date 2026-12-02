from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from dataclasses import replace
from threading import Event

import pandas as pd
# pyrefly: ignore [missing-import]
import pytest
# pyrefly: ignore [missing-import]
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.engine import make_url

from app.pipeline.publication import publish as publish_module
from app.pipeline.load import load_gold_to_postgres
from app.pipeline.sinan.columns import CANONICAL_GOLD_COLUMNS
from app.pipeline.sinan.gold import aggregate
from app.pipeline.sinan.silver import transform
from app.pipeline.reference.ibge.catalog import InMemoryMunicipalityCatalog
from app.pipeline.reference.ibge.models import CatalogMetadata, Municipality
from app.pipeline.veterinary.clinical_gold import aggregate_eligible, load_clinical_gold_to_postgres

pytestmark = pytest.mark.integration


@pytest.fixture(scope="session")
def postgres_engine():
    database_url = os.environ.get("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip(
            "TEST_DATABASE_URL não definida — testes de integração pulados. "
            "Ver README (seção de testes) para configurar o banco de testes."
        )

    if not (make_url(database_url).database or "").endswith("_test"):
        raise RuntimeError("TEST_DATABASE_URL deve apontar para banco com sufixo _test")
    engine = create_engine(database_url)
    try:
        with engine.connect() as conn:
            version = conn.execute(text(
                "SELECT version FROM nss_schema.version WHERE component = 'analytics'"
            )).scalar_one()
        assert version == "0005", "Prepare o PostgreSQL de teste com a imagem NSS-database"
        yield engine
    finally:
        engine.dispose()


@pytest.fixture(autouse=True)
def _limpar_fato_entre_testes(postgres_engine):
    """Cada teste começa com fato_casos vazio, mas preserva as dimensões
    (incluindo as linhas sentinela) — evita interferência entre testes
    sem precisar recriar o schema inteiro a cada um (lento)."""
    yield
    with postgres_engine.begin() as conn:
        for table in (
            "analytics.fato_casos",
            "analytics.pipeline_publications",
            "analytics.pipeline_current_publication",
            "analytics.pipeline_metadata_current",
            "analytics.pipeline_metadata_history",
            "analytics_animal.fato_clinical",
            "analytics_animal.fato_esporo_historical",
            "analytics_animal.pipeline_metadata_current",
            "analytics_animal.pipeline_metadata_history",
        ):
            conn.execute(text(f"DELETE FROM {table}"))


def _gold_exemplo(cases_total: int = 5) -> pd.DataFrame:
    return pd.DataFrame({
        "year": [2026],
        "month": [1],
        "cd_mun": ["3301009"],
        "nm_mun": ["Campos dos Goytacazes"],
        "cd_uf": ["33"],
        "nm_uf": ["Rio de Janeiro"],
        "cases_total": [cases_total],
    })


def _publish(engine, gold_df, disease_codigo="DENG", batch_id="b1", **overrides):
    options = dict(year=2026, municipios=["3301009"],
                   expected_cases_total=int(gold_df["cases_total"].sum()),
                   snapshot_complete=True, source_extracted_at=datetime(2026, 1, 1, tzinfo=UTC))
    options.update(overrides)
    return load_gold_to_postgres(engine, gold_df, disease_codigo, batch_id, **options)


def _catalog():
    return InMemoryMunicipalityCatalog(
        [Municipality("3301009", "330100", "Campos dos Goytacazes", "33", "RJ", "Rio de Janeiro", 2025)],
        CatalogMetadata(
            "ibge-dtb-test", 2025, "fixture", "fixture://dtb",
            "2026-01-01T00:00:00Z", "a" * 64, content_sha256="c" * 64,
        ),
    )


def test_load_gold_to_postgres_cria_linha_no_fato(postgres_engine):
    gold_df = _gold_exemplo(cases_total=5)
    _publish(postgres_engine, gold_df, disease_codigo="DENG", batch_id="b1")

    with postgres_engine.connect() as conn:
        row = conn.execute(
            text("SELECT cases_total FROM analytics.fato_casos WHERE disease_codigo = 'DENG'")
        ).fetchone()

    assert row is not None
    assert row.cases_total == 5


def test_publicacao_registra_release_ibge_e_tipo_de_escopo(postgres_engine):
    _publish(
        postgres_engine,
        _gold_exemplo(),
        "DENG",
        "ibge-b1",
        ibge_catalog=_catalog(),
        geographic_scope_type="UFs",
    )
    with postgres_engine.connect() as conn:
        row = conn.execute(text("""
            SELECT p.ibge_catalog_id, p.ibge_catalog_sha256, p.geographic_scope_type,
                   p.geographic_scope_sha256,
                   r.reference_year, r.content_sha256
            FROM analytics.pipeline_publications p
            JOIN analytics.reference_catalog_releases r
              ON r.catalog_id = p.ibge_catalog_id
            WHERE p.batch_id = 'ibge-b1'
        """)).one()
    assert row.ibge_catalog_id == "ibge-dtb-test"
    assert row.ibge_catalog_sha256 == "a" * 64
    assert row.geographic_scope_type == "UFs"
    assert row.geographic_scope_sha256 is not None
    assert len(row.geographic_scope_sha256) == 64
    assert row.reference_year == 2025
    assert row.content_sha256 == "c" * 64


def test_publicacao_multi_uf_preserva_catalogo_e_fks_municipais(postgres_engine):
    municipalities = [
        Municipality("3301009", "330100", "Campos dos Goytacazes", "33", "RJ", "Rio de Janeiro", 2025),
        Municipality("3550308", "355030", "São Paulo", "35", "SP", "São Paulo", 2025),
    ]
    catalog = InMemoryMunicipalityCatalog(
        municipalities,
        CatalogMetadata(
            "ibge-dtb-multi-uf", 2025, "fixture", "fixture://dtb-multi-uf",
            "2026-01-01T00:00:00Z", "d" * 64, content_sha256="e" * 64,
        ),
    )
    gold = pd.DataFrame({
        "year": [2026, 2026],
        "month": [1, 1],
        "cd_mun": [item.code7 for item in municipalities],
        "nm_mun": [item.name for item in municipalities],
        "cd_uf": [item.uf_code for item in municipalities],
        "nm_uf": [item.uf_name for item in municipalities],
        "cases_total": [2, 3],
    })

    _publish(
        postgres_engine, gold, "DENG", "multi-uf-b1",
        municipios=[item.code7 for item in municipalities],
        ibge_catalog=catalog, geographic_scope_type="UFs",
    )

    with postgres_engine.connect() as conn:
        facts = conn.execute(text(
            "SELECT cd_mun, cases_total FROM analytics.fato_casos "
            "WHERE batch_id = 'multi-uf-b1' ORDER BY cd_mun"
        )).all()
        publications = conn.execute(text(
            "SELECT cd_mun, ibge_catalog_id, geographic_scope_type "
            "FROM analytics.pipeline_publications "
            "WHERE batch_id = 'multi-uf-b1' ORDER BY cd_mun"
        )).all()
        dimensions = conn.execute(text(
            "SELECT cd_mun, cd_uf FROM analytics.dim_municipio "
            "WHERE cd_mun IN ('3301009', '3550308') ORDER BY cd_mun"
        )).all()

    assert [tuple(row) for row in facts] == [("3301009", 2), ("3550308", 3)]
    assert all(row.ibge_catalog_id == "ibge-dtb-multi-uf" for row in publications)
    assert all(row.geographic_scope_type == "UFs" for row in publications)
    assert [tuple(row) for row in dimensions] == [("3301009", "33"), ("3550308", "35")]


def test_publicacao_rejeita_reuso_de_catalog_id_com_hash_diferente(postgres_engine):
    catalog = _catalog()
    _publish(postgres_engine, _gold_exemplo(), "DENG", "immutable-1", ibge_catalog=catalog)
    changed_metadata = replace(catalog.metadata, sha256="b" * 64)
    changed_catalog = InMemoryMunicipalityCatalog(catalog.municipalities(), changed_metadata)

    with pytest.raises(ValueError, match="imutável"):
        _publish(
            postgres_engine, _gold_exemplo(), "DENG", "immutable-2",
            ibge_catalog=changed_catalog,
        )

    with postgres_engine.connect() as conn:
        assert conn.execute(text(
            "SELECT sha256 FROM analytics.reference_catalog_releases "
            "WHERE catalog_id = 'ibge-dtb-test'"
        )).scalar_one() == "a" * 64


def test_publicacao_registra_metricas_de_reconciliacao(postgres_engine):
    _publish(
        postgres_engine,
        _gold_exemplo(),
        "DENG",
        "metrics-b1",
        quality_metrics={
            "source_rows": 10,
            "resolved_rows": 6,
            "discarded_rows": 4,
            "aggregation_reduction": 1,
            "invalid_municipality_rows": 0,
            "out_of_scope_rows": 4,
            "uf_mismatch_rows": 0,
        },
    )
    with postgres_engine.connect() as conn:
        row = conn.execute(text("""
            SELECT source_rows, resolved_rows, discarded_rows, aggregation_reduction,
                   invalid_municipality_rows, out_of_scope_rows, uf_mismatch_rows
            FROM analytics.pipeline_publications
            WHERE batch_id = 'metrics-b1'
        """)).one()
        execution = conn.execute(text("""
            SELECT source_rows, resolved_rows, discarded_rows, aggregation_reduction,
                   invalid_municipality_rows, out_of_scope_rows, uf_mismatch_rows
            FROM analytics.pipeline_execution_metrics
            WHERE batch_id = 'metrics-b1'
        """)).one()
    assert tuple(row) == (0, 0, 0, 0, 0, 0, 0)
    assert tuple(execution) == (10, 6, 4, 1, 0, 4, 0)


def test_snapshot_substitui_contagem_em_vez_de_duplicar(postgres_engine):
    # Simula o SINAN "corrigindo" o número de um período já carregado
    # anteriormente (atualização retroativa) — não deve duplicar a linha.
    _publish(postgres_engine, _gold_exemplo(cases_total=5), "DENG", "b1")
    _publish(postgres_engine, _gold_exemplo(cases_total=8), "DENG", "b2")

    with postgres_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT cases_total FROM analytics.fato_casos "
                "WHERE disease_codigo = 'DENG' AND ano = 2026 AND mes = 1"
            )
        ).fetchall()

    assert len(rows) == 1
    assert rows[0].cases_total == 8


def test_metadata_republicacao_reflete_meses_e_preserva_historico(postgres_engine):
    first = _gold_exemplo(5)
    _publish(postgres_engine, first, batch_id="metadata-b1")
    second = pd.concat([_gold_exemplo(3), _gold_exemplo(7)], ignore_index=True)
    second.loc[1, "month"] = 2
    _publish(
        postgres_engine, second, batch_id="metadata-b2",
        source_extracted_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    third = second.iloc[[1]].copy()
    third["cases_total"] = 4
    _publish(
        postgres_engine, third, batch_id="metadata-b3",
        source_extracted_at=datetime(2026, 1, 3, tzinfo=UTC),
    )

    with postgres_engine.connect() as conn:
        current = conn.execute(text(
            "SELECT batch_id, available_months FROM analytics.pipeline_metadata_current "
            "WHERE disease_codigo = 'DENG' AND ano = 2026"
        )).one()
        history = conn.execute(text(
            "SELECT batch_id FROM analytics.pipeline_metadata_history "
            "WHERE disease_codigo = 'DENG' AND ano = 2026 ORDER BY batch_id"
        )).scalars().all()

    assert current.batch_id == "metadata-b3"
    assert list(current.available_months) == [2]
    assert history == ["metadata-b1", "metadata-b2", "metadata-b3"]


def test_metadata_recalcula_municipality_only(postgres_engine):
    unmapped = _gold_exemplo()
    unmapped["notification_territory_status"] = "UNMAPPED_NOTIFICATION_UNIT"
    _publish(postgres_engine, unmapped, batch_id="metadata-scope-1")
    mapped = _gold_exemplo()
    mapped["notification_territory_status"] = "NOTIFICATION_DISTRICT_ONLY"
    _publish(
        postgres_engine, mapped, batch_id="metadata-scope-2",
        source_extracted_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    with postgres_engine.connect() as conn:
        assert conn.execute(text(
            "SELECT municipality_only FROM analytics.pipeline_metadata_current "
            "WHERE disease_codigo = 'DENG' AND ano = 2026"
        )).scalar_one() is False


def test_escopo_brasil_remove_municipio_desaparecido_do_snapshot_ativo(postgres_engine):
    other = _gold_exemplo(2)
    other["cd_mun"] = "3302403"
    other["nm_mun"] = "Macaé"
    _publish(
        postgres_engine, pd.concat([_gold_exemplo(), other], ignore_index=True),
        batch_id="metadata-scope-b1", municipios=["3301009", "3302403"],
        geographic_scope_type="BRAZIL",
    )
    _publish(
        postgres_engine, _gold_exemplo(4), batch_id="metadata-scope-b2",
        municipios=["3301009"], geographic_scope_type="BRAZIL",
        source_extracted_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    with postgres_engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(*) FROM analytics.fato_casos WHERE cd_mun = '3302403'"
        )).scalar_one() == 0
        assert conn.execute(text(
            "SELECT count(*) FROM analytics.pipeline_current_publication "
            "WHERE cd_mun = '3302403'"
        )).scalar_one() == 0


def test_load_gold_to_postgres_popula_unidade_saude_quando_presente(postgres_engine):
    gold_df = _gold_exemplo()
    gold_df["ID_UNIDADE"] = "0729884"
    gold_df["nm_unidade"] = "BEDALAB"
    gold_df["razao_social_unidade"] = "INSTITUTO DE MEDICINA NUCLEAR E ENDOCRINOLOGIA LTDA"
    gold_df["tp_unidade"] = 39

    _publish(postgres_engine, gold_df, "DENG", "b1")

    with postgres_engine.connect() as conn:
        row = conn.execute(
            text("SELECT nm_unidade FROM analytics.dim_unidade_saude WHERE cd_unidade = '0729884'")
        ).fetchone()

    assert row is not None
    assert row.nm_unidade == "BEDALAB"


def test_publicacao_cadastra_municipio_da_unidade_fora_da_notificacao(postgres_engine):
    municipalities = [
        Municipality("3301009", "330100", "Campos dos Goytacazes", "33", "RJ", "Rio de Janeiro", 2025),
        Municipality("3302403", "330240", "Macaé", "33", "RJ", "Rio de Janeiro", 2025),
    ]
    catalog = InMemoryMunicipalityCatalog(
        municipalities,
        CatalogMetadata(
            "ibge-dtb-cnes-fk", 2025, "fixture", "fixture://dtb-cnes-fk",
            "2026-01-01T00:00:00Z", "f" * 64, content_sha256="e" * 64,
        ),
    )
    gold = _gold_exemplo()
    gold["ID_UNIDADE"] = "0729884"
    gold["cd_mun_unidade"] = "3302403"
    gold["nm_unidade"] = "Unidade de Macaé"

    _publish(
        postgres_engine, gold, batch_id="cnes-fk-b1", ibge_catalog=catalog,
    )

    with postgres_engine.connect() as conn:
        unit = conn.execute(text(
            "SELECT cd_mun FROM analytics.dim_unidade_saude "
            "WHERE cd_unidade = '0729884'"
        )).scalar_one()
        municipality = conn.execute(text(
            "SELECT nm_mun FROM analytics.dim_municipio WHERE cd_mun = '3302403'"
        )).scalar_one()

    assert unit == "3302403"
    assert municipality == "Macaé"


def test_carga_sem_enriquecimento_nao_apaga_municipio_da_unidade(postgres_engine):
    municipalities = [
        Municipality("3301009", "330100", "Campos dos Goytacazes", "33", "RJ", "Rio de Janeiro", 2025),
        Municipality("3302403", "330240", "Macaé", "33", "RJ", "Rio de Janeiro", 2025),
    ]
    catalog = InMemoryMunicipalityCatalog(
        municipalities,
        CatalogMetadata(
            "ibge-dtb-cnes-preserve", 2025, "fixture", "fixture://dtb-cnes-preserve",
            "2026-01-01T00:00:00Z", "1" * 64, content_sha256="2" * 64,
        ),
    )
    first = _gold_exemplo()
    first["ID_UNIDADE"] = "0729884"
    first["cd_mun_unidade"] = "3302403"
    first["nm_unidade"] = "Unidade de Macaé"
    _publish(postgres_engine, first, batch_id="cnes-preserve-b1", ibge_catalog=catalog)

    second = _gold_exemplo()
    second["ID_UNIDADE"] = "0729884"
    second["nm_unidade"] = None
    _publish(
        postgres_engine, second, batch_id="cnes-preserve-b2", ibge_catalog=catalog,
        source_extracted_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    with postgres_engine.connect() as conn:
        row = conn.execute(text(
            "SELECT cd_mun, nm_unidade FROM analytics.dim_unidade_saude "
            "WHERE cd_unidade = '0729884'"
        )).one()

    assert tuple(row) == ("3302403", "Unidade de Macaé")


def test_sentinela_unidade_nao_identificada_preserva_descricao_curada(postgres_engine):
    # Gold sem ID_UNIDADE -> cai no código sentinela ('0000000'). A
    # descrição "Não identificado", seedada pela migration, não pode ser
    # sobrescrita por um upsert que não a conheça.
    _publish(postgres_engine, _gold_exemplo(), "DENG", "b1")

    with postgres_engine.connect() as conn:
        row = conn.execute(
            text("SELECT nm_unidade FROM analytics.dim_unidade_saude WHERE cd_unidade = '0000000'")
        ).fetchone()

    assert row is not None
    assert row.nm_unidade == "Não identificado"


def test_upsert_dim_municipio_preserva_dados_ja_existentes(postgres_engine):
    _publish(postgres_engine, _gold_exemplo(), "DENG", "b1")

    with postgres_engine.connect() as conn:
        row = conn.execute(
            text("SELECT nm_mun, nm_uf FROM analytics.dim_municipio WHERE cd_mun = '3301009'")
        ).fetchone()

    assert row is not None
    assert row.nm_mun == "Campos dos Goytacazes"
    assert row.nm_uf == "Rio de Janeiro"


def test_snapshot_remove_grupo_que_mudou_de_classificacao(postgres_engine):
    previous = _gold_exemplo(10)
    previous["CLASSI_FIN"] = "9"
    confirmed = _gold_exemplo(5)
    confirmed["CLASSI_FIN"] = "10"
    _publish(postgres_engine, pd.concat([previous, confirmed], ignore_index=True))
    current = _gold_exemplo(15)
    current["CLASSI_FIN"] = "10"
    _publish(postgres_engine, current, batch_id="b2")
    with postgres_engine.connect() as conn:
        rows = conn.execute(text("SELECT cd_classificacao, cases_total FROM analytics.fato_casos")).all()
    assert [tuple(row) for row in rows] == [("10", 15)]


def test_snapshot_preserva_outros_anos_doencas_e_municipios(postgres_engine):
    _publish(postgres_engine, _gold_exemplo(5))
    _publish(postgres_engine, _gold_exemplo(7), "CHIK")
    older = _gold_exemplo(8)
    older["year"] = 2025
    _publish(postgres_engine, older, year=2025)
    other_city = _gold_exemplo(9)
    other_city["cd_mun"] = "3302403"
    other_city["nm_mun"] = "Macaé"
    _publish(postgres_engine, other_city, municipios=["3302403"])
    _publish(postgres_engine, _gold_exemplo(2), batch_id="b2")
    with postgres_engine.connect() as conn:
        rows = conn.execute(text("SELECT disease_codigo, ano, cd_mun, cases_total FROM analytics.fato_casos")).all()
    assert set(map(tuple, rows)) == {
        ("DENG", 2026, "3301009", 2), ("CHIK", 2026, "3301009", 7),
        ("DENG", 2025, "3301009", 8), ("DENG", 2026, "3302403", 9),
    }


def test_snapshot_sobreposto_substitui_apenas_municipios_do_recorte(postgres_engine):
    first = pd.concat([_gold_exemplo(5), pd.DataFrame({
        "year": [2026], "month": [1], "cd_mun": ["3302403"],
        "nm_mun": ["Macaé"], "cd_uf": ["33"],
        "nm_uf": ["Rio de Janeiro"], "cases_total": [7],
    })], ignore_index=True)
    _publish(
        postgres_engine, first, municipios=["3301009", "3302403"],
        expected_cases_total=12,
    )

    second = pd.concat([_gold_exemplo(11), pd.DataFrame({
        "year": [2026], "month": [1], "cd_mun": ["3302502"],
        "nm_mun": ["Niterói"], "cd_uf": ["33"],
        "nm_uf": ["Rio de Janeiro"], "cases_total": [13],
    })], ignore_index=True)
    _publish(
        postgres_engine, second, batch_id="b2",
        municipios=["3301009", "3302502"], expected_cases_total=24,
    )

    with postgres_engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT cd_mun, cases_total FROM analytics.fato_casos ORDER BY cd_mun"
        )).all()

    assert [tuple(row) for row in rows] == [
        ("3301009", 11), ("3302403", 7), ("3302502", 13),
    ]


def test_snapshot_remove_municipio_que_passou_a_zero(postgres_engine):
    cities = ["3301009", "3302403"]
    other = _gold_exemplo(3)
    other["cd_mun"] = "3302403"
    other["nm_mun"] = "Macaé"
    _publish(postgres_engine, pd.concat([_gold_exemplo(), other], ignore_index=True), municipios=cities)
    _publish(postgres_engine, _gold_exemplo(4), batch_id="b2", municipios=cities)
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM analytics.fato_casos WHERE cd_mun = '3302403'")).scalar_one() == 0
        row = conn.execute(text("SELECT cases_total, groups_total FROM analytics.pipeline_publications WHERE batch_id = 'b2' AND cd_mun = '3302403'")).one()
    assert tuple(row) == (0, 0)


def test_snapshot_repetido_nao_duplica_fatos_nem_publicacao(postgres_engine):
    _publish(postgres_engine, _gold_exemplo())
    _publish(postgres_engine, _gold_exemplo())
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT sum(cases_total) FROM analytics.fato_casos")).scalar_one() == 5
        assert conn.execute(text("SELECT count(*) FROM analytics.pipeline_publications")).scalar_one() == 1


def test_snapshot_vazio_bloqueado_preserva_dados(postgres_engine):
    _publish(postgres_engine, _gold_exemplo())
    with pytest.raises(ValueError, match="Gold vazia"):
        _publish(postgres_engine, _gold_exemplo().iloc[:0], batch_id="b2")
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT sum(cases_total) FROM analytics.fato_casos")).scalar_one() == 5


def test_snapshot_zero_validado_remove_fatos_e_bloqueia_snapshot_antigo(postgres_engine):
    initial = datetime(2026, 1, 1, tzinfo=UTC)
    _publish(postgres_engine, _gold_exemplo(), source_extracted_at=initial)
    _publish(postgres_engine, _gold_exemplo().iloc[:0], batch_id="b2", allow_empty=True,
             source_extracted_at=initial + timedelta(days=1))
    with pytest.raises(ValueError, match="antigo"):
        _publish(postgres_engine, _gold_exemplo(), batch_id="b3", source_extracted_at=initial)
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM analytics.fato_casos")).scalar_one() == 0
        assert conn.execute(text("SELECT count(*) FROM analytics.pipeline_publications")).scalar_one() == 2


def test_falha_apos_delete_reverte_fatos_dimensoes_e_publicacao(postgres_engine, monkeypatch):
    _publish(postgres_engine, _gold_exemplo())
    revised = _gold_exemplo(10)
    revised["ID_UNIDADE"] = "9999999"
    def fail(*args):
        raise RuntimeError("falha simulada depois do DELETE")
    monkeypatch.setattr(publish_module, "insert_fato_casos", fail)
    with pytest.raises(RuntimeError, match="falha simulada"):
        _publish(postgres_engine, revised, batch_id="b2")
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT cases_total, batch_id FROM analytics.fato_casos")).one() == (5, "b1")
        assert conn.execute(text("SELECT count(*) FROM analytics.dim_unidade_saude WHERE cd_unidade = '9999999'")).scalar_one() == 0
        assert conn.execute(text("SELECT count(*) FROM analytics.pipeline_publications WHERE batch_id = 'b2'")).scalar_one() == 0


def test_totais_divergentes_bloqueiam_publicacao_sem_alterar_banco(postgres_engine):
    _publish(postgres_engine, _gold_exemplo())
    with pytest.raises(ValueError, match="diverge"):
        _publish(postgres_engine, _gold_exemplo(10), expected_cases_total=11, batch_id="b2")
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT cases_total FROM analytics.fato_casos")).scalar_one() == 5


def test_colisoes_normalizadas_sao_somadas_e_semana_preservada(postgres_engine):
    first = _gold_exemplo(2)
    first["CLASSI_FIN"] = ""
    first["SEM_NOT"] = "202602"
    second = first.copy()
    second["CLASSI_FIN"] = None
    second["cases_total"] = 3
    _publish(postgres_engine, pd.concat([first, second], ignore_index=True))
    with postgres_engine.connect() as conn:
        row = conn.execute(text("SELECT cases_total, semana_notif FROM analytics.fato_casos")).one()
    assert tuple(row) == (5, 202602)


def test_silver_gold_canonica_e_carga_preservam_notificacoes(postgres_engine):
    bronze = pd.DataFrame({
        "DT_NOTIFIC": ["20260110", "20260110"], "ID_MUNICIP": ["3301009", "3301009"],
        "SG_UF_NOT": ["33", "33"], "NU_NOTIFIC": ["1", "2"],
        "CS_SEXO": ["F", "F"], "ANO_NASC": ["1990", "1990"],
        "SEM_NOT": ["202602", "202602"], "CLASSI_FIN": ["", None], "EVOLUCAO": ["1", "1"],
    })
    silver = transform(bronze, 2026)
    gold = aggregate(silver, "DENG", CANONICAL_GOLD_COLUMNS)
    _publish(postgres_engine, gold, expected_cases_total=len(silver))
    with postgres_engine.connect() as conn:
        row = conn.execute(text("""
            SELECT cases_total, semana_notif, cd_classificacao, cd_sexo, ano_nascimento
            FROM analytics.fato_casos
        """)).one()
    assert tuple(row) == (2, 202602, "NI", "F", 1990)


def test_publicacao_mantem_snapshot_anterior_visivel_e_bloqueia_recorte(postgres_engine, monkeypatch):
    _publish(postgres_engine, _gold_exemplo())
    inserted = Event()
    release = Event()
    original_insert = publish_module.insert_fato_casos
    def pause(conn, facts):
        original_insert(conn, facts)
        inserted.set()
        if not release.wait(10):
            raise RuntimeError("timeout do teste")
    monkeypatch.setattr(publish_module, "insert_fato_casos", pause)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(_publish, postgres_engine, _gold_exemplo(10), batch_id="b2")
        try:
            assert inserted.wait(10)
            with postgres_engine.begin() as conn:
                assert conn.execute(text("SELECT cases_total FROM analytics.fato_casos")).scalar_one() == 5
                assert conn.execute(text("SELECT pg_try_advisory_xact_lock(hashtext('nss:sinan:DENG:2026'))")).scalar_one() is False
        finally:
            release.set()
        future.result(timeout=10)
    with postgres_engine.connect() as conn:
        assert conn.execute(text("SELECT cases_total FROM analytics.fato_casos")).scalar_one() == 10


def test_publicacoes_concorrentes_do_mesmo_recorte_preservam_um_snapshot_atual(postgres_engine):
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(_publish, postgres_engine, _gold_exemplo(5), batch_id="concurrent-a"),
            pool.submit(_publish, postgres_engine, _gold_exemplo(10), batch_id="concurrent-b"),
        ]
        for future in futures:
            future.result(timeout=30)

    with postgres_engine.connect() as conn:
        fact = conn.execute(text(
            "SELECT count(*), sum(cases_total) FROM analytics.fato_casos "
            "WHERE disease_codigo='DENG' AND ano=2026 AND cd_mun='3301009'"
        )).one()
        current = conn.execute(text(
            "SELECT count(*) FROM analytics.pipeline_current_publication "
            "WHERE disease_codigo='DENG' AND ano=2026 AND cd_mun='3301009'"
        )).scalar_one()
        history = conn.execute(text(
            "SELECT count(*) FROM analytics.pipeline_publications "
            "WHERE disease_codigo='DENG' AND ano=2026 AND cd_mun='3301009'"
        )).scalar_one()

    assert fact.count == 1
    assert fact.sum in (5, 10)
    assert current == 1
    assert history == 2


def test_gold_clinica_publica_em_tabela_independente_e_idempotente(postgres_engine):
    records = pd.DataFrame([
        {"source_record_id": "clinical-a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 0, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": datetime(2026, 1, 10).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-1"},
        {"source_record_id": "clinical-b", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 0, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": None, "territory_basis": "UNKNOWN_TERRITORY", "municipality_ibge": None, "neighborhood_id": None},
    ])
    gold = aggregate_eligible(records)
    _publish(postgres_engine, _gold_exemplo(7), disease_codigo="DENG", batch_id="hist-b1")
    load_clinical_gold_to_postgres(postgres_engine, gold, "clinical-b1")
    load_clinical_gold_to_postgres(postgres_engine, gold, "clinical-b1")
    next_gold = aggregate_eligible(records.iloc[[0]].copy())
    load_clinical_gold_to_postgres(postgres_engine, next_gold, "clinical-b2")

    with postgres_engine.connect() as conn:
        clinical = conn.execute(text("SELECT batch_id, count(*), sum(cases_total) FROM analytics_animal.fato_clinical WHERE batch_id IN ('clinical-b1','clinical-b2') AND source_dataset='VET_NOTIFICATION_CLINICAL' GROUP BY batch_id ORDER BY batch_id")).all()
        metadata = conn.execute(text("SELECT batch_id, total_cases, mapped_cases, unknown_territory_cases, available_years, publication_fingerprint FROM analytics_animal.pipeline_metadata_current WHERE source_dataset='VET_NOTIFICATION_CLINICAL'")).one()
        historical = conn.execute(text("SELECT count(*) FROM analytics.fato_casos WHERE batch_id='hist-b1'" )).scalar_one()
    assert [tuple(row) for row in clinical] == [("clinical-b1", 2, 2), ("clinical-b2", 1, 1)]
    assert metadata.batch_id == "clinical-b2"
    assert metadata.total_cases == 1
    assert metadata.mapped_cases == 1
    assert metadata.unknown_territory_cases == 0
    assert list(metadata.available_years) == [2026]
    assert len(metadata.publication_fingerprint) == 64
    assert historical == 1


def test_gold_clinica_publica_snapshot_vazio(postgres_engine):
    empty_records = pd.DataFrame(columns=[
        "source_record_id", "disease_code", "species_code", "sex_code",
        "castration_code", "age_band_code", "breed_name", "is_mixed_breed",
        "notification_date", "territory_basis", "municipality_ibge", "neighborhood_id",
    ])
    gold = aggregate_eligible(empty_records)
    load_clinical_gold_to_postgres(postgres_engine, gold, "clinical-empty")

    with postgres_engine.connect() as conn:
        current = conn.execute(text(
            "SELECT batch_id, total_cases, mapped_cases, unknown_territory_cases, available_years "
            "FROM analytics_animal.pipeline_metadata_current "
            "WHERE source_dataset='VET_NOTIFICATION_CLINICAL'"
        )).one()
        facts = conn.execute(text(
            "SELECT count(*) FROM analytics_animal.fato_clinical "
            "WHERE source_dataset='VET_NOTIFICATION_CLINICAL' AND batch_id='clinical-empty'"
        )).scalar_one()

    assert tuple(current) == ("clinical-empty", 0, 0, 0, [])
    assert facts == 0


def test_gold_clinica_concurrent_batches_keep_one_complete_current_snapshot(postgres_engine):
    first = pd.DataFrame([
        {"source_record_id": "concurrent-a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 1, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": datetime(2026, 1, 10).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-1"},
    ])
    second = pd.DataFrame([
        {"source_record_id": "concurrent-b", "disease_code": "ESPORO", "species_code": 2, "sex_code": "M", "castration_code": 1, "age_band_code": 2, "breed_name": "Canino", "is_mixed_breed": False, "notification_date": datetime(2026, 1, 11).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-2"},
    ])
    batches = {"clinical-c1": aggregate_eligible(first), "clinical-c2": aggregate_eligible(second)}

    with ThreadPoolExecutor(max_workers=2) as workers:
        futures = [
            workers.submit(
                load_clinical_gold_to_postgres, postgres_engine, gold, batch_id,
                source_extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
            for batch_id, gold in batches.items()
        ]
        for future in futures:
            future.result()

    with postgres_engine.connect() as conn:
        current = conn.execute(text("SELECT batch_id, total_cases FROM analytics_animal.pipeline_metadata_current WHERE source_dataset='VET_NOTIFICATION_CLINICAL'")).one()
        current_fact_total = conn.execute(text("SELECT sum(cases_total) FROM analytics_animal.fato_clinical WHERE source_dataset='VET_NOTIFICATION_CLINICAL' AND batch_id=:batch_id"), {"batch_id": current.batch_id}).scalar_one()
        history_count = conn.execute(text("SELECT count(*) FROM analytics_animal.pipeline_metadata_history WHERE source_dataset='VET_NOTIFICATION_CLINICAL' AND batch_id IN ('clinical-c1','clinical-c2')")).scalar_one()

    assert current.batch_id in batches
    assert current.total_cases == current_fact_total == int(batches[current.batch_id]["cases_total"].sum())
    assert history_count == 2


def test_gold_clinica_rejeita_batch_id_reutilizado_com_conteudo_diferente(postgres_engine):
    first = pd.DataFrame([
        {"source_record_id": "immutable-a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 1, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": datetime(2026, 1, 10).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-1"},
    ])
    second = first.copy()
    second["species_code"] = 2
    load_clinical_gold_to_postgres(postgres_engine, aggregate_eligible(first), "clinical-immutable")

    with pytest.raises(ValueError, match="reutilizado"):
        load_clinical_gold_to_postgres(postgres_engine, aggregate_eligible(second), "clinical-immutable")

    with postgres_engine.connect() as conn:
        current = conn.execute(text("SELECT batch_id, total_cases FROM analytics_animal.pipeline_metadata_current WHERE source_dataset='VET_NOTIFICATION_CLINICAL'")).one()
        fact_species = conn.execute(text("SELECT species_code FROM analytics_animal.fato_clinical WHERE batch_id='clinical-immutable'")).scalar_one()
    assert tuple(current) == ("clinical-immutable", 1)
    assert fact_species == 1


def test_gold_clinica_rejeita_snapshot_antigo_sem_reverter_o_vigente(postgres_engine):
    records = pd.DataFrame([
        {"source_record_id": "monotonic-a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 1, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": datetime(2026, 1, 10).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-1"},
    ])
    gold = aggregate_eligible(records)
    load_clinical_gold_to_postgres(
        postgres_engine, gold, "clinical-newer",
        source_extracted_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    with pytest.raises(ValueError, match="desatualizada"):
        load_clinical_gold_to_postgres(
            postgres_engine, gold, "clinical-older",
            source_extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
        )

    with postgres_engine.connect() as conn:
        current = conn.execute(text("SELECT batch_id FROM analytics_animal.pipeline_metadata_current WHERE source_dataset='VET_NOTIFICATION_CLINICAL'")).scalar_one()
        assert conn.execute(text("SELECT count(*) FROM analytics_animal.fato_clinical WHERE batch_id='clinical-older'")).scalar_one() == 0
    assert current == "clinical-newer"


def test_gold_clinica_invalid_batch_rolls_back_facts_and_metadata(postgres_engine):
    records = pd.DataFrame([
        {"source_record_id": "rollback-a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 1, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": datetime(2026, 1, 10).date(), "territory_basis": "ANIMAL_RESIDENCE_VERIFIED", "municipality_ibge": "3301009", "neighborhood_id": "N-1"},
    ])
    valid = aggregate_eligible(records)
    load_clinical_gold_to_postgres(postgres_engine, valid, "clinical-valid")
    invalid = valid.copy()
    invalid["species_code"] = 99

    with pytest.raises(IntegrityError):
        load_clinical_gold_to_postgres(postgres_engine, invalid, "clinical-invalid")

    with postgres_engine.connect() as conn:
        current = conn.execute(text("SELECT batch_id, total_cases FROM analytics_animal.pipeline_metadata_current WHERE source_dataset='VET_NOTIFICATION_CLINICAL'")).one()
        facts = conn.execute(text("SELECT batch_id, sum(cases_total) FROM analytics_animal.fato_clinical WHERE source_dataset='VET_NOTIFICATION_CLINICAL' GROUP BY batch_id ORDER BY batch_id")).all()
        invalid_history = conn.execute(text("SELECT count(*) FROM analytics_animal.pipeline_metadata_history WHERE source_dataset='VET_NOTIFICATION_CLINICAL' AND batch_id='clinical-invalid'")).scalar_one()

    assert tuple(current) == ("clinical-valid", 1)
    assert [tuple(row) for row in facts] == [("clinical-valid", 1)]
    assert invalid_history == 0
