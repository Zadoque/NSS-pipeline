"""Gold histórica ESPORO: granularidade exclusivamente municipal."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from ..atomic_io import write_json_atomic, write_parquet_atomic

BASE_DIR = Path("/data")
MUNICIPALITY_CODES = {"área Campos dos Goytacazes-RJ": ("3301009", "Campos dos Goytacazes", "RJ")}
SOURCE_DATASET = "ESPORO_HISTORICAL_GABRIEL"
EXPECTED_CNES = "6298109"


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


def _age_band_code(value: str) -> int:
    return {
        "Não informado": 0,
        "< 1 ano": 1,
        "1 - 3 anos": 2,
        "4 - 6 anos": 3,
        "7 - 10 anos": 4,
        "> 10 anos": 5,
    }[value]


def _label(value: object) -> str:
    if pd.isna(value) or not str(value).strip():
        return "Não informado"
    return str(value).strip()


def _species_code(value: str) -> int:
    normalized = value.casefold()
    if normalized == "felino":
        return 1
    if normalized == "canino":
        return 2
    return 0


def _sex_code(value: str) -> str:
    normalized = value.casefold()
    if normalized in {"f", "femea", "fêmea"}:
        return "F"
    if normalized in {"m", "macho"}:
        return "M"
    return "i"


def _castration_code(value: str) -> int:
    normalized = value.casefold()
    if normalized in {"sim", "s", "castrado"}:
        return 2
    if normalized in {"nao", "não", "n", "inteiro"}:
        return 1
    return 0


def _normalized_breed(value: str) -> str:
    normalized = value.casefold().replace("-", " ").replace("_", " ")
    compact = " ".join(normalized.split())
    if not compact or compact == "não informado":
        return "NI"
    if compact in {"srd", "srd (sem raça definida)", "sem raça definida"}:
        return "SRD"
    if "shih" in compact and "tzu" in compact:
        return "SHIH_TZU"
    if "dachshund" in compact or "teckel" in compact:
        return "DACHSHUND"
    return compact.upper()


def aggregate(df: pd.DataFrame) -> pd.DataFrame:
    required = {
        "data_notificacao", "municipio_notificacao_original", "Espécie do animal",
        "Sexo do animal", "Idade do Animal", "Castrado", "Raça", "Raça [Outros]",
        "cnes", "cnes_original",
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Silver ESPORO sem colunas obrigatórias: {sorted(missing)}")
    work = df.copy()
    resolved = work["municipio_notificacao_original"].map(MUNICIPALITY_CODES)
    work["cd_mun"] = resolved.map(lambda x: x[0] if isinstance(x, tuple) else pd.NA).astype("string")
    work["notification_municipality_ibge"] = work["cd_mun"]
    work["nm_mun"] = resolved.map(lambda x: x[1] if isinstance(x, tuple) else pd.NA).astype("string")
    work["cd_uf"] = resolved.map(lambda x: x[2] if isinstance(x, tuple) else pd.NA).astype("string")
    dates = pd.to_datetime(work["data_notificacao"], errors="coerce")
    work["notification_date"] = dates.dt.date
    work["date_status"] = dates.notna().map({True: "AVAILABLE", False: "UNKNOWN_DATE"})
    work["year"] = dates.dt.year.astype("Int64")
    work["month"] = dates.dt.month.astype("Int64")
    work["species"] = work["Espécie do animal"].map(_label).astype("string")
    work["species_code"] = work["species"].map(_species_code).astype("int64")
    work["species_label"] = work["species"]
    work["sex"] = work["Sexo do animal"].map(_label).astype("string")
    work["sex_code"] = work["sex"].map(_sex_code).astype("string")
    work["sex_label"] = work["sex"]
    work["castration"] = work["Castrado"].map(_label).astype("string")
    work["castration_code"] = work["castration"].map(_castration_code).astype("int64")
    work["castration_label"] = work["castration"]
    work["age_band"] = work["Idade do Animal"].map(_age_band).astype("string")
    work["age_band_code"] = work["age_band"].map(_age_band_code).astype("int64")
    work["raw_breed"] = work["Raça [Outros]"].where(
        work["Raça"].astype("string").str.strip().eq("Outros"), work["Raça"]
    ).map(_label).astype("string")
    work["breed"] = work["raw_breed"]
    work["normalized_breed"] = work["raw_breed"].map(_normalized_breed).astype("string")
    work["raw_cnes"] = work["cnes_original"].map(_label).astype("string")
    work["cnes_validation_status"] = work["raw_cnes"].map(
        lambda value: "MISSING" if value == "Não informado" else
        "VALIDATED" if value == EXPECTED_CNES else "IRREGULAR"
    ).astype("string")
    work["geographic_level"] = "MUNICIPALITY"
    work["geographic_basis"] = "NOTIFICATION_MUNICIPALITY"
    work["source_dataset"] = SOURCE_DATASET
    work["bairro_id"] = pd.Series(pd.NA, index=work.index, dtype="string")
    work["distrito_id"] = pd.Series(pd.NA, index=work.index, dtype="string")
    groups = [
        "notification_municipality_ibge", "notification_date", "year", "month",
        "date_status", "species_code", "species_label", "sex_code", "sex_label",
        "castration_code", "castration_label", "age_band_code", "age_band",
        "raw_breed", "normalized_breed", "raw_cnes", "cnes_validation_status",
    ]
    return (
        work.groupby(groups, dropna=False, observed=True)
        .size()
        .reset_index(name="cases_total")
        .assign(
            disease="ESPORO",
            source_dataset=SOURCE_DATASET,
            geographic_granularity="MUNICIPAL",
            geographic_level="MUNICIPALITY",
            geographic_basis="NOTIFICATION_MUNICIPALITY",
            provenance_field="Municípío de Notificação",
            date_field="Data da Notificação",
            bairro_id=pd.NA,
            distrito_id=pd.NA,
            cd_mun=lambda frame: frame["notification_municipality_ibge"],
            nm_mun=pd.NA,
            cd_uf=pd.NA,
            species=lambda frame: frame["species_label"],
            sex=lambda frame: frame["sex_label"],
            breed=lambda frame: frame["raw_breed"],
            cnes=lambda frame: frame["raw_cnes"],
        )
    )[
        [
            "disease", "source_dataset", "geographic_granularity", "geographic_level",
            "geographic_basis", "provenance_field", "date_field",
            "notification_municipality_ibge", "notification_date", "year", "month",
            "date_status", "species_code", "species_label", "sex_code", "sex_label",
            "castration_code", "castration_label", "age_band_code", "age_band",
            "raw_breed", "normalized_breed", "raw_cnes", "cnes_validation_status",
            "cd_mun", "nm_mun", "cd_uf", "species", "sex", "breed", "cnes",
            "bairro_id", "distrito_id", "cases_total",
        ]
    ]


def transform_file(source: Path, run_at: datetime | None = None) -> Path:
    source = Path(source)
    run_at = run_at or datetime.now(UTC)
    silver = pd.read_parquet(source)
    result = aggregate(silver)
    directory = BASE_DIR / "gold" / "esporo_historical" / f"batch_id={run_at.strftime('%Y%m%dT%H%M%SZ')}"
    destination = directory / "data.parquet"
    write_parquet_atomic(result, destination)
    write_json_atomic({"disease": "ESPORO", "source_dataset": SOURCE_DATASET, "rows": int(len(result)), "input_rows": int(len(silver)), "cases_total": int(result["cases_total"].sum()), "geographic_granularity": "MUNICIPAL", "geographic_level": "MUNICIPALITY", "geographic_basis": "NOTIFICATION_MUNICIPALITY", "neighborhoods": False, "districts": False, "date_field": "Data da Notificação", "age_unknown_label": "Não informado", "unknown_age_rows": int((result["age_band_code"] == 0).mul(result["cases_total"]).sum()), "provenance": "Municípío de Notificação; CNES preservado apenas como metadado"}, directory / "metadata.json")
    return destination
