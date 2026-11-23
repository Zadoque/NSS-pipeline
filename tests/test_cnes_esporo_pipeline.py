import json
from zipfile import ZipFile
from datetime import UTC, datetime

import pandas as pd
import pytest

from app.pipeline.cnes import bronze as cnes_bronze
from app.pipeline.cnes import silver as cnes_silver
from app.pipeline.esporo import bronze as esporo_bronze
from app.pipeline.esporo import run as esporo_run


def test_transform_cnes_normalizes_codes_and_keeps_last_duplicate():
    source = pd.DataFrame(
        {
            "codigo_cnes": [12, 12],
            "nome_fantasia": ["antigo", "atual"],
            "codigo_municipio": [3301009, 3301009],
            "codigo_tipo_unidade": [1, 2],
            "campo_ignorado": ["x", "y"],
        }
    )

    result = cnes_silver.transform_cnes(source)

    assert result.loc[1, [
        "cd_unidade", "nm_unidade", "codigo_municipio", "tp_unidade",
    ]].to_dict() == {
        "cd_unidade": "0000012",
        "nm_unidade": "atual",
        "codigo_municipio": "3301009",
        "tp_unidade": 2,
    }
    assert result.loc[1, "coordinate_source"] == "UNRESOLVED"
    assert result.loc[1, "geocoding_status"] == "NOT_REQUESTED"


def test_transform_cnes_resolves_canonical_municipality_with_catalog():
    from app.pipeline.reference.ibge.catalog import InMemoryMunicipalityCatalog
    from app.pipeline.reference.ibge.models import CatalogMetadata, Municipality

    catalog = InMemoryMunicipalityCatalog(
        [Municipality("3301009", "330100", "Campos", "33", "RJ", "Rio", 2025)],
        CatalogMetadata("test", 2025, "fixture", "fixture://", "2026-01-01T00:00:00Z", "hash"),
    )
    result = cnes_silver.transform_cnes(
        pd.DataFrame({"codigo_cnes": [12], "codigo_municipio": ["330100"]}),
        catalog=catalog,
    )
    assert result.loc[0, "cd_mun"] == "3301009"
    assert result.loc[0, "municipality_resolution_status"] == "VALID"


def test_transform_cnes_sinaliza_municipio_retornado_fora_do_solicitado():
    from app.pipeline.reference.ibge.catalog import InMemoryMunicipalityCatalog
    from app.pipeline.reference.ibge.models import CatalogMetadata, Municipality

    catalog = InMemoryMunicipalityCatalog(
        [
            Municipality("3301009", "330100", "Campos", "33", "RJ", "Rio", 2025),
            Municipality("3305000", "330500", "São João da Barra", "33", "RJ", "Rio", 2025),
        ],
        CatalogMetadata("test", 2025, "fixture", "fixture://", "2026-01-01T00:00:00Z", "hash"),
    )
    result = cnes_silver.transform_cnes(
        pd.DataFrame({"codigo_cnes": [12], "codigo_municipio": ["330500"]}),
        catalog=catalog,
        municipality_code7="3301009",
    )

    assert pd.isna(result.loc[0, "cd_mun"])
    assert result.loc[0, "municipality_resolution_status"] == "OUT_OF_SCOPE"


def test_transform_cnes_preserva_endereco_da_api_legada():
    result = cnes_silver.transform_cnes(
        pd.DataFrame(
            {
                "codigo_cnes": [12],
                "codigo_municipio": [3301009],
                "codigo_cep_estabelecimento": ["28035100"],
                "endereco_estabelecimento": ["Rua do Teste"],
                "numero_estabelecimento": ["20"],
            }
        )
    )

    assert result.loc[0, ["cep", "logradouro", "numero"]].to_dict() == {
        "cep": "28035100",
        "logradouro": "Rua do Teste",
        "numero": "20",
    }


def test_transform_cnes_aceita_coordenada_de_fernando_de_noronha():
    result = cnes_silver.transform_cnes(
        pd.DataFrame(
            {
                "codigo_cnes": [12],
                "codigo_municipio": [260545],
                "latitude_estabelecimento_decimo_grau": [-3.85],
                "longitude_estabelecimento_decimo_grau": [-32.42],
            }
        )
    )

    assert result.loc[0, "coordinate_source"] == "CNES"


def test_transform_cnes_trata_coordenada_nullable_ausente_como_nao_resolvida():
    result = cnes_silver.transform_cnes(
        pd.DataFrame(
            {
                "codigo_cnes": [12],
                "codigo_municipio": [330100],
                "latitude_estabelecimento_decimo_grau": pd.Series([pd.NA], dtype="Float64"),
                "longitude_estabelecimento_decimo_grau": pd.Series([pd.NA], dtype="Float64"),
            }
        )
    )

    assert result.loc[0, "coordinate_source"] == "UNRESOLVED"


def test_fetch_estabelecimentos_rejeita_limit_invalido(monkeypatch):
    with pytest.raises(ValueError, match="maior que zero"):
        cnes_bronze.fetch_estabelecimentos("3301009", limit=0)


def test_fetch_estabelecimentos_rejeita_geocodigo_unicode_sem_catalogo():
    with pytest.raises(ValueError, match="código municipal IBGE"):
        cnes_bronze.fetch_estabelecimentos("３３０１００９")


def test_transform_cnes_file_publishes_metadata(tmp_path, monkeypatch):
    source = tmp_path / "bronze.parquet"
    pd.DataFrame({"codigo_cnes": [12], "codigo_municipio": [3301009]}).to_parquet(
        source, index=False
    )
    monkeypatch.setattr(cnes_silver, "BASE_DIR", tmp_path / "data")

    result = cnes_silver.transform_cnes_file(
        source, "3301009", run_at=datetime(2026, 10, 29, tzinfo=UTC)
    )

    metadata = json.loads(result.with_name("metadata.json").read_text(encoding="utf-8"))
    assert result.exists()
    assert metadata["rows"] == 1
    assert metadata["dropped_rows"] == 0


def _cnes_archive(tmp_path, payload: str):
    archive = tmp_path / "cnes-estabelecimentos.zip"
    with ZipFile(archive, "w") as bundle:
        bundle.writestr("cnes_estabelecimentos_cadastrados_set_2026.csv", payload.encode("latin1"))
    return archive


def test_fetch_estabelecimentos_usa_cnes_nacional_pysus_e_normaliza_zero(tmp_path, monkeypatch):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path)
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(
        tmp_path,
        "CO_CNES;CO_IBGE;NO_FANTASIA;NO_BAIRRO\n"
        "729884;330100;BEDALAB;Centro\n"
        "6829538;330100;BEDALAB;Pelinca\n"
        "9999999;330500;Outro;Centro\n",
    )
    monkeypatch.setattr(cnes_bronze, "_download_latest_cnes_csv", lambda: archive)

    result = cnes_bronze.fetch_estabelecimentos("3301009")

    assert result["codigo_cnes"].tolist() == ["0729884", "6829538"]
    assert result["codigo_municipio"].tolist() == ["330100", "330100"]


def test_fetch_estabelecimentos_ignora_candidatos_externos_fora_do_pysus(tmp_path, monkeypatch):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path / "data")
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(
        tmp_path,
        "CO_CNES;CO_IBGE;NO_FANTASIA\n"
        "729884;330100;Oficial\n",
    )
    repo_root = tmp_path / "repo"
    module_path = repo_root / "app" / "pipeline" / "cnes" / "bronze.py"
    module_path.parent.mkdir(parents=True)
    module_path.touch()
    candidates = repo_root / "territories" / "reference" / "cnes_google_candidates.csv"
    candidates.parent.mkdir(parents=True)
    candidates.write_text(
        "codigo_cnes,codigo_municipio,nome_fantasia\n"
        "9999999,330100,Externo\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(cnes_bronze, "__file__", str(module_path))
    monkeypatch.setattr(cnes_bronze, "_download_latest_cnes_csv", lambda: archive)

    result = cnes_bronze.fetch_estabelecimentos("3301009")

    assert result["codigo_cnes"].tolist() == ["0729884"]


def test_fetch_estabelecimentos_sanitiza_zip_pysus_invalido(tmp_path, monkeypatch):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path / "data")
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = tmp_path / "invalid.zip"
    archive.write_text("invalid", encoding="utf-8")
    monkeypatch.setattr(cnes_bronze, "_download_latest_cnes_csv", lambda: archive)

    with pytest.raises(RuntimeError, match="não foi possível baixar ou ler o ZIP CNES pelo PySUS"):
        cnes_bronze.fetch_estabelecimentos("3301009")


def test_fetch_estabelecimentos_reutiliza_snapshot_nacional(tmp_path, monkeypatch, mocker):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path)
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(
        tmp_path, "CO_CNES;CO_IBGE\n1;330100\n",
    )
    download = mocker.patch.object(cnes_bronze, "_download_latest_cnes_csv", return_value=archive)

    cnes_bronze.fetch_estabelecimentos("3301009")
    cnes_bronze.fetch_estabelecimentos("3302403")

    download.assert_called_once()


def test_fetch_estabelecimentos_le_csv_zip_baixado_pelo_pysus(mocker, tmp_path, monkeypatch):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path)
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(tmp_path, (
        "CO_CNES;CO_IBGE;NO_FANTASIA;NO_BAIRRO\n"
        "729884;330100;BEDALAB;Centro\n"
    ))
    mocker.patch.object(cnes_bronze, "_download_latest_cnes_csv", return_value=archive)

    result = cnes_bronze.fetch_estabelecimentos("3301009")

    assert result.iloc[0]["codigo_cnes"] == "0729884"
    assert result.iloc[0]["bairro_estabelecimento"] == "Centro"


def test_fetch_estabelecimentos_uses_validated_catalog_crosswalk(mocker, tmp_path, monkeypatch):
    from app.pipeline.reference.ibge.catalog import InMemoryMunicipalityCatalog
    from app.pipeline.reference.ibge.models import CatalogMetadata, Municipality

    catalog = InMemoryMunicipalityCatalog(
        [Municipality("3301009", "330100", "Campos", "33", "RJ", "Rio", 2025)],
        CatalogMetadata("test", 2025, "fixture", "fixture://", "2026-01-01T00:00:00Z", "hash"),
    )
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path)
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(tmp_path, "CO_CNES;CO_IBGE\n1;330100\n")
    download = mocker.patch.object(cnes_bronze, "_download_latest_cnes_csv", return_value=archive)

    cnes_bronze.fetch_estabelecimentos("3301009", catalog=catalog)

    download.assert_called_once()


def test_latest_csv_resource_selects_newest_csv_only():
    from types import SimpleNamespace

    selected = cnes_bronze._latest_csv_resource([
        SimpleNamespace(format="PDF", name="Dicionário de dados"),
        SimpleNamespace(format="CSV", name="Estabelecimentos - 2025"),
        SimpleNamespace(format="CSV", name="Estabelecimentos - 2026"),
    ])

    assert selected.name == "Estabelecimentos - 2026"


def test_latest_cnes_csv_name_uses_latest_competence():
    assert cnes_bronze._latest_csv_name([
        "cnes_estabelecimentos_cadastrados_jan_2026.csv",
        "cnes_estabelecimentos_cadastrados_set_2026.csv",
        "cnes_estabelecimentos_cadastrados_dez_2025.csv",
    ]) == "cnes_estabelecimentos_cadastrados_set_2026.csv"


def test_fetch_estabelecimentos_normaliza_schema_cnes_2026(tmp_path, monkeypatch):
    monkeypatch.setattr(cnes_bronze, "BASE_DIR", tmp_path)
    monkeypatch.setattr(cnes_bronze, "_NATIONAL_CNES", None)
    archive = _cnes_archive(
        tmp_path,
        "CNES;IBGE;NOME_FANTASIA;NOME_EMPRESARIAL;TIPO_UNIDADE;LATITUDE;LONGITUDE;CEP;LOGRADOURO;NUMERO\n"
        "729884;330100;BEDALAB;BEDA LTDA;39;-21.75;-41.32;28035100;Rua do Teste;20\n",
    )
    monkeypatch.setattr(cnes_bronze, "_download_latest_cnes_csv", lambda: archive)

    result = cnes_bronze.fetch_estabelecimentos("3301009")

    assert result.iloc[0][["codigo_cnes", "codigo_municipio", "nome_fantasia", "nome_razao_social"]].to_dict() == {
        "codigo_cnes": "0729884", "codigo_municipio": "330100",
        "nome_fantasia": "BEDALAB", "nome_razao_social": "BEDA LTDA",
    }


def test_esporo_run_passes_same_run_timestamp_to_silver(mocker, tmp_path):
    bronze = tmp_path / "bronze.parquet"
    silver = tmp_path / "silver.parquet"
    mocker.patch.object(esporo_run, "injestion_esporo", return_value=bronze)
    transform = mocker.patch.object(esporo_run, "transform_file", return_value=silver)
    gold = mocker.patch.object(esporo_run, "transform_gold_file", return_value=tmp_path / "gold.parquet")

    esporo_run.run(tmp_path / "source.csv")

    assert transform.call_args.args == (bronze,)
    assert transform.call_args.kwargs["run_at"].tzinfo is UTC
    assert gold.call_args.args == (silver,)
    assert gold.call_args.kwargs["run_at"].tzinfo is UTC


def test_write_bronze_esporo_writes_rows_and_columns(tmp_path, monkeypatch):
    monkeypatch.setattr(esporo_bronze, "BASE_DIR", tmp_path / "data")

    result = esporo_bronze.write_bronze_esporo(pd.DataFrame({"animal": ["Mia"]}), 2026)

    metadata = json.loads(result.with_name("metadata.json").read_text(encoding="utf-8"))
    assert result.exists()
    assert metadata["rows"] == 1
    assert metadata["columns"] == ["animal"]
