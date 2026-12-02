from datetime import UTC, datetime

import pandas as pd

from app.pipeline.esporo.gold import aggregate, transform_file


def _silver(rows):
    return pd.DataFrame(rows)


def test_historical_gold_is_municipal_only_and_keeps_unknown_age_and_breed():
    result = aggregate(_silver([
        {"data_notificacao": pd.Timestamp("2025-08-13"), "municipio_notificacao_original": "área Campos dos Goytacazes-RJ", "Espécie do animal": "Felino", "Sexo do animal": None, "Idade do Animal": None, "Castrado": None, "Raça": "Outros", "Raça [Outros]": "SHIH TZU", "cnes": "6298109", "cnes_original": "6298109"},
        {"data_notificacao": pd.Timestamp("2025-08-14"), "municipio_notificacao_original": "área Campos dos Goytacazes-RJ", "Espécie do animal": "Canino", "Sexo do animal": "Macho", "Idade do Animal": "1 - 3 anos", "Castrado": "Sim", "Raça": "SRD (sem raça definida)", "Raça [Outros]": None, "cnes": "6298109", "cnes_original": "6298109"},
    ]))
    assert result["cases_total"].sum() == 2
    assert result["geographic_granularity"].eq("MUNICIPAL").all()
    assert result["bairro_id"].isna().all() and result["distrito_id"].isna().all()
    assert set(result["age_band"]) == {"Não informado", "1 - 3 anos"}
    assert "SHIH TZU" in set(result["breed"])
    assert set(result["year"]) == {2025}
    assert set(result["month"]) == {8}
    assert set(result["source_dataset"]) == {"ESPORO_HISTORICAL_GABRIEL"}
    assert set(result["notification_municipality_ibge"]) == {"3301009"}
    assert set(result["age_band_code"]) == {0, 2}
    assert set(result["normalized_breed"]) == {"SHIH_TZU", "SRD"}


def test_historical_gold_writes_provenance_metadata(tmp_path, monkeypatch):
    from app.pipeline.esporo import gold
    monkeypatch.setattr(gold, "BASE_DIR", tmp_path / "data")
    source = tmp_path / "silver.parquet"
    _silver([{"data_notificacao": pd.Timestamp("2025-08-13"), "municipio_notificacao_original": "área Campos dos Goytacazes-RJ", "Espécie do animal": "Felino", "Sexo do animal": "Femea", "Idade do Animal": None, "Castrado": None, "Raça": "SRD (sem raça definida)", "Raça [Outros]": None, "cnes": "6298109", "cnes_original": "6298109"}]).to_parquet(source)
    output = transform_file(source, datetime(2026, 11, 20, tzinfo=UTC))
    metadata = __import__("json").loads(output.with_name("metadata.json").read_text())
    assert metadata["geographic_granularity"] == "MUNICIPAL"
    assert metadata["source_dataset"] == "ESPORO_HISTORICAL_GABRIEL"
    assert metadata["neighborhoods"] is False
    assert metadata["districts"] is False
    assert metadata["input_rows"] == 1
