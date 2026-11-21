"""Gold histórica ESPORO: granularidade exclusivamente municipal."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from ..atomic_io import write_json_atomic, write_parquet_atomic

BASE_DIR = Path("/data")
MUNICIPALITY_CODES = {"área Campos dos Goytacazes-RJ": ("3301009", "Campos dos Goytacazes", "RJ")}


def _age_band(value: object) -> str:
    if pd.isna(value) or not str(value).strip():
        return "Não informado"
    text = str(value).strip().lower()
    if "<" in text and "1" in text:
        return "< 1 ano"
    if "1 - 3" in text:
        return "1 - 3 anos"
    if "4 - 6" in text:
        return "4 - 6 anos"
    if "7 - 10" in text:
        return "7 - 10 anos"
    if ">" in text and "10" in text:
        return "> 10 anos"
    return "Não informado"


def aggregate(df: pd.DataFrame) -> pd.DataFrame:
    required = {"data_notificacao", "municipio_notificacao_original", "Espécie do animal", "Sexo do animal", "Idade do Animal", "Raça", "Raça [Outros]", "cnes"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Silver ESPORO sem colunas obrigatórias: {sorted(missing)}")
    work = df.copy()
    resolved = work["municipio_notificacao_original"].map(MUNICIPALITY_CODES)
    work["cd_mun"] = resolved.map(lambda x: x[0] if isinstance(x, tuple) else pd.NA).astype("string")
    work["nm_mun"] = resolved.map(lambda x: x[1] if isinstance(x, tuple) else pd.NA).astype("string")
    work["cd_uf"] = resolved.map(lambda x: x[2] if isinstance(x, tuple) else pd.NA).astype("string")
    work["year"] = work["data_notificacao"].dt.year.astype("Int64")
    work["month"] = work["data_notificacao"].dt.month.astype("Int64")
    work["species"] = work["Espécie do animal"].astype("string").fillna("Não informado")
    work["sex"] = work["Sexo do animal"].astype("string").fillna("Não informado")
    work["age_band"] = work["Idade do Animal"].map(_age_band).astype("string")
    work["breed"] = work["Raça [Outros]"].where(work["Raça"].astype("string").str.strip().eq("Outros"), work["Raça"]).astype("string").fillna("Não informado")
    work["bairro_id"] = pd.Series(pd.NA, index=work.index, dtype="string")
    work["distrito_id"] = pd.Series(pd.NA, index=work.index, dtype="string")
    groups = ["cd_mun", "nm_mun", "cd_uf", "year", "month", "species", "sex", "age_band", "breed", "cnes", "bairro_id", "distrito_id"]
    return work.groupby(groups, dropna=False, observed=True).size().reset_index(name="cases_total").assign(disease="ESPORO", source_dataset="ESPORO_HISTORICAL", geographic_granularity="MUNICIPAL", geographic_basis="MUNICIPALITY_OF_NOTIFICATION", provenance_field="Municípío de Notificação", date_field="Data da Notificação")[ ["disease", "source_dataset", "geographic_granularity", "geographic_basis", "provenance_field", "date_field", *groups, "cases_total"] ]


def transform_file(source: Path, run_at: datetime | None = None) -> Path:
    source = Path(source)
    run_at = run_at or datetime.now(UTC)
    silver = pd.read_parquet(source)
    result = aggregate(silver)
    directory = BASE_DIR / "gold" / "esporo_historical" / f"batch_id={run_at.strftime('%Y%m%dT%H%M%SZ')}"
    destination = directory / "data.parquet"
    write_parquet_atomic(result, destination)
    write_json_atomic({"disease": "ESPORO", "source_dataset": "ESPORO_HISTORICAL", "rows": int(len(result)), "input_rows": int(len(silver)), "geographic_granularity": "MUNICIPAL", "neighborhoods": False, "districts": False, "date_field": "Data da Notificação", "age_unknown_label": "Não informado", "provenance": "Municípío de Notificação + CNES válido como metadado"}, directory / "metadata.json")
    return destination
