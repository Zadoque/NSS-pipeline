"""Aggregate validated veterinary notifications into a sanitized clinical Gold."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ..atomic_io import write_json_atomic, write_parquet_atomic

BASE_DIR = Path("/data")
SOURCE_DATASET = "VET_NOTIFICATION_CLINICAL"
SOURCE_VIEW = "veterinary.v_ingestion_eligible"
REQUIRED_COLUMNS = {
    "source_record_id", "disease_code", "species_code", "sex_code",
    "castration_code", "age_band_code", "breed_name", "is_mixed_breed",
    "notification_date", "territory_basis", "municipality_ibge", "neighborhood_id",
}
AGE_LABELS = {
    0: "Não informado", 1: "< 1 ano", 2: "1 - 3 anos", 3: "4 - 6 anos",
    4: "7 - 10 anos", 5: "> 10 anos",
}
TERRITORY_BASES = {"ANIMAL_RESIDENCE_VERIFIED", "ANIMAL_EXPOSURE_VERIFIED", "UNKNOWN_TERRITORY"}
PERSISTED_COLUMNS = [
    "source_dataset", "geographic_basis", "disease_code", "year", "month", "date_status",
    "municipality_ibge", "territory_basis", "neighborhood_id", "species_code", "sex_code",
    "age_band", "breed", "is_mixed_breed", "cases_total", "batch_id",
]


def extract_eligible(engine) -> pd.DataFrame:
    """Read only the sanitized database view; credentials stay with the caller."""
    return pd.read_sql_query(text("""
        SELECT source_record_id, disease_code, species_code, sex_code,
               castration_code, age_band_code, breed_name, is_mixed_breed,
               notification_date, territory_basis, municipality_ibge, neighborhood_id
        FROM veterinary.v_ingestion_eligible
    """), engine)


def aggregate_eligible(records: pd.DataFrame) -> pd.DataFrame:
    """Return only aggregate epidemiological dimensions, never tutor/clinic data."""
    missing = REQUIRED_COLUMNS - set(records.columns)
    if missing:
        raise ValueError(f"Gold clínica sem colunas obrigatórias: {sorted(missing)}")
    if records["source_record_id"].duplicated().any():
        raise ValueError("Gold clínica recebeu registro de origem duplicado")

    work = records.copy()
    dates = pd.to_datetime(work["notification_date"], errors="coerce")
    invalid_date = work["notification_date"].notna() & dates.isna()
    if invalid_date.any():
        raise ValueError("Gold clínica recebeu data de notificação inválida")
    work["year"] = dates.dt.year.astype("Int64")
    work["month"] = dates.dt.month.astype("Int64")
    work["date_status"] = work["notification_date"].isna().map({True: "UNKNOWN_DATE", False: "AVAILABLE"})

    work["territory_basis"] = work["territory_basis"].fillna("UNKNOWN_TERRITORY").astype("string")
    if not work["territory_basis"].isin(TERRITORY_BASES).all():
        raise ValueError("Gold clínica recebeu base territorial inválida")
    work["municipality_ibge"] = work["municipality_ibge"].astype("string").str.strip()
    work["neighborhood_id"] = work["neighborhood_id"].astype("string").str.strip()
    unknown = work["municipality_ibge"].isna() | work["municipality_ibge"].eq("")
    work.loc[unknown, ["municipality_ibge", "neighborhood_id"]] = pd.NA
    work.loc[unknown, "territory_basis"] = "UNKNOWN_TERRITORY"

    work["species_code"] = work["species_code"].astype("Int64")
    work["sex_code"] = work["sex_code"].fillna("i").astype("string")
    work["age_band"] = work["age_band_code"].fillna(0).astype("int64").map(AGE_LABELS)
    if work["age_band"].isna().any():
        raise ValueError("Gold clínica recebeu faixa etária inválida")
    work["breed"] = work["breed_name"].replace(r"^\s*$", pd.NA, regex=True).fillna("Não informado").astype("string")
    work["is_mixed_breed"] = work["is_mixed_breed"].fillna(False).astype(bool)

    groups = [
        "disease_code", "year", "month", "date_status", "municipality_ibge",
        "territory_basis", "neighborhood_id", "species_code", "sex_code",
        "age_band", "breed", "is_mixed_breed",
    ]
    return (
        work.groupby(groups, dropna=False, observed=True)
        .size()
        .reset_index(name="cases_total")
        .assign(source_dataset=SOURCE_DATASET, geographic_basis="VERIFIED_CLINICAL_NOTIFICATION")
        [["source_dataset", "geographic_basis", *groups, "cases_total"]]
    )


def transform_file(source: Path, run_at: datetime | None = None) -> Path:
    source = Path(source)
    run_at = run_at or datetime.now(UTC)
    records = pd.read_parquet(source)
    return _write_artifact(records, run_at)


def transform_from_database(engine, run_at: datetime | None = None) -> Path:
    """Build a clinical Gold artifact from validated notifications only."""
    records = extract_eligible(engine)
    return _write_artifact(records, run_at or datetime.now(UTC))


def load_clinical_gold_to_postgres(
    engine: Engine,
    gold: pd.DataFrame,
    batch_id: str,
    *,
    source_extracted_at: datetime | None = None,
) -> None:
    """Publish clinical facts and their metadata snapshot atomically."""
    if not isinstance(batch_id, str) or not 1 <= len(batch_id) <= 20:
        raise ValueError("batch_id clínico inválido")
    missing = set(PERSISTED_COLUMNS[:-1]) - set(gold.columns)
    if missing:
        raise ValueError(f"Gold clínica sem colunas de publicação: {sorted(missing)}")
    if not gold.empty and not gold["source_dataset"].eq(SOURCE_DATASET).all():
        raise ValueError("Gold clínica com source_dataset divergente")
    extracted_at = source_extracted_at or datetime.now(UTC)
    fingerprint_rows = gold[PERSISTED_COLUMNS[:-1]].copy().astype(object)
    fingerprint_rows = fingerprint_rows.where(pd.notna(fingerprint_rows), None)
    fingerprint_rows = fingerprint_rows.sort_values(
        PERSISTED_COLUMNS[:-1], na_position="first"
    ).reset_index(drop=True)
    fingerprint = hashlib.sha256(
        pd.util.hash_pandas_object(fingerprint_rows, index=False).values.tobytes()
    ).hexdigest()
    rows = gold.copy()
    rows["batch_id"] = batch_id
    rows = rows[PERSISTED_COLUMNS].astype(object).where(pd.notna(rows), None)
    statement = text("""
        INSERT INTO analytics_animal.fato_clinical
          (source_dataset, geographic_basis, disease_code, ano, mes, date_status,
           municipality_ibge, territory_basis, neighborhood_id, species_code, sex_code,
           age_band, breed, is_mixed_breed, cases_total, batch_id)
        VALUES
          (:source_dataset, :geographic_basis, :disease_code, :year, :month, :date_status,
           :municipality_ibge, :territory_basis, :neighborhood_id, :species_code, :sex_code,
           :age_band, :breed, :is_mixed_breed, :cases_total, :batch_id)
        ON CONFLICT ON CONSTRAINT fato_clinical_unique DO UPDATE SET
          cases_total = EXCLUDED.cases_total, loaded_at = now()
    """)
    with engine.begin() as conn:
        conn.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
            {"key": f"nss:animal:{SOURCE_DATASET}"},
        )
        current = conn.execute(
            text("""
                SELECT batch_id, source_extracted_at
                FROM analytics_animal.pipeline_metadata_current
                WHERE source_dataset=:source FOR UPDATE
            """),
            {"source": SOURCE_DATASET},
        ).one_or_none()
        existing_fingerprint = conn.execute(
            text("""
                SELECT publication_fingerprint
                FROM analytics_animal.pipeline_metadata_history
                WHERE source_dataset=:source AND batch_id=:batch
            """),
            {"source": SOURCE_DATASET, "batch": batch_id},
        ).scalar_one_or_none()
        if existing_fingerprint is not None:
            if existing_fingerprint != fingerprint:
                raise ValueError("batch_id clínico reutilizado com conteúdo diferente")
            return
        if current is not None and current.source_extracted_at > extracted_at:
            raise ValueError("publicação clínica desatualizada; snapshot vigente foi preservado")

        if not rows.empty:
            conn.execute(statement, rows.to_dict(orient="records"))
        published_at = datetime.now(UTC)
        total_cases = int(gold["cases_total"].sum()) if not gold.empty else 0
        mapped_cases = (
            int(gold.loc[gold["municipality_ibge"].notna(), "cases_total"].sum())
            if not gold.empty
            else 0
        )
        years = sorted(
            int(year)
            for year in gold["year"].dropna().astype(int).unique()
        ) if not gold.empty else []
        metadata = {
            "source_dataset": SOURCE_DATASET,
            "batch_id": batch_id,
            "source_extracted_at": extracted_at,
            "published_at": published_at,
            "geographic_level": "MUNICIPALITY",
            "geographic_basis": "NOTIFICATION_MUNICIPALITY",
            "total_cases": total_cases,
            "mapped_cases": mapped_cases,
            "unknown_territory_cases": total_cases - mapped_cases,
            "available_years": years,
            "publication_fingerprint": fingerprint,
        }
        conn.execute(
            text("""
                INSERT INTO analytics_animal.pipeline_metadata_history
                  (source_dataset, batch_id, source_extracted_at, published_at,
                   geographic_level, geographic_basis, total_cases, mapped_cases,
                   unknown_territory_cases, available_years, publication_fingerprint)
                VALUES
                  (:source_dataset, :batch_id, :source_extracted_at, :published_at,
                   :geographic_level, :geographic_basis, :total_cases, :mapped_cases,
                   :unknown_territory_cases, :available_years, :publication_fingerprint)
                ON CONFLICT (source_dataset, batch_id) DO NOTHING
            """),
            metadata,
        )
        conn.execute(
            text("""
                INSERT INTO analytics_animal.pipeline_metadata_current
                  (source_dataset, batch_id, source_extracted_at, published_at,
                   geographic_level, geographic_basis, total_cases, mapped_cases,
                   unknown_territory_cases, available_years, publication_fingerprint)
                VALUES
                  (:source_dataset, :batch_id, :source_extracted_at, :published_at,
                   :geographic_level, :geographic_basis, :total_cases, :mapped_cases,
                   :unknown_territory_cases, :available_years, :publication_fingerprint)
                ON CONFLICT (source_dataset) DO UPDATE SET
                  batch_id = EXCLUDED.batch_id,
                  source_extracted_at = EXCLUDED.source_extracted_at,
                  published_at = EXCLUDED.published_at,
                  geographic_level = EXCLUDED.geographic_level,
                  geographic_basis = EXCLUDED.geographic_basis,
                  total_cases = EXCLUDED.total_cases,
                  mapped_cases = EXCLUDED.mapped_cases,
                  unknown_territory_cases = EXCLUDED.unknown_territory_cases,
                  available_years = EXCLUDED.available_years,
                  publication_fingerprint = EXCLUDED.publication_fingerprint
            """),
            metadata,
        )


def _write_artifact(records: pd.DataFrame, run_at: datetime) -> Path:
    result = aggregate_eligible(records)
    batch_id = run_at.strftime("%Y%m%d%H%M%S%f")
    directory = BASE_DIR / "gold" / "veterinary_clinical" / f"batch_id={batch_id}"
    destination = directory / "data.parquet"
    write_parquet_atomic(result, destination)
    write_json_atomic({
        "source_dataset": SOURCE_DATASET,
        "batch_id": batch_id,
        "source_view": SOURCE_VIEW,
        "gold_target": "clinical",
        "input_rows": int(len(records)),
        "groups": int(len(result)),
        "cases_total": int(result["cases_total"].sum()),
        "unknown_territory_rows": int(records["municipality_ibge"].isna().sum()),
        "unknown_date_rows": int(records["notification_date"].isna().sum()),
        "excluded_personal_fields": ["submitted_by", "clinic_id", "source_event_id"],
    }, directory / "metadata.json")
    return destination
