"""Publicação atômica da Gold histórica ESPORO."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from .gold import SOURCE_DATASET

PERSISTED_COLUMNS = [
    "source_dataset", "geographic_level", "geographic_basis",
    "notification_municipality_ibge", "notification_date", "year", "month",
    "date_status", "species_code", "species_label", "sex_code", "sex_label",
    "castration_code", "castration_label", "age_band_code", "age_band",
    "raw_breed", "normalized_breed", "raw_cnes", "cnes_validation_status",
    "cases_total", "batch_id",
]


def load_historical_gold_to_postgres(
    engine: Engine,
    gold: pd.DataFrame,
    batch_id: str,
    *,
    source_extracted_at: datetime | None = None,
) -> None:
    """Replace the current historical snapshot and retain metadata history."""
    if not isinstance(batch_id, str) or not 1 <= len(batch_id) <= 20:
        raise ValueError("batch_id histórico inválido")
    missing = set(PERSISTED_COLUMNS[:-1]) - set(gold.columns)
    if missing:
        raise ValueError(f"Gold histórica sem colunas de publicação: {sorted(missing)}")
    if not gold.empty and not gold["source_dataset"].eq(SOURCE_DATASET).all():
        raise ValueError("Gold histórica com source_dataset divergente")

    rows = gold.copy()
    rows["batch_id"] = batch_id
    rows = rows[PERSISTED_COLUMNS].astype(object).where(pd.notna(rows), None)
    records = rows.to_dict(orient="records")
    extracted_at = source_extracted_at or datetime.now(UTC)
    published_at = datetime.now(UTC)
    total_cases = int(gold["cases_total"].sum()) if not gold.empty else 0
    mapped_cases = (
        int(gold.loc[gold["notification_municipality_ibge"].notna(), "cases_total"].sum())
        if not gold.empty else 0
    )
    years = sorted(int(year) for year in gold["year"].dropna().astype(int).unique()) if not gold.empty else []
    weighted = lambda column, value: int(gold.loc[gold[column] == value, "cases_total"].sum()) if not gold.empty else 0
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
        "publication_fingerprint": hashlib.sha256(
            f"{SOURCE_DATASET}:{batch_id}:{total_cases}".encode("utf-8")
        ).hexdigest(),
        "unknown_age_cases": weighted("age_band_code", 0),
        "unknown_date_cases": weighted("date_status", "UNKNOWN_DATE"),
        "unknown_breed_cases": weighted("normalized_breed", "NI"),
        "unknown_species_cases": weighted("species_code", 0),
        "unknown_sex_cases": weighted("sex_code", "i"),
        "unknown_castration_cases": weighted("castration_code", 0),
        "unavailable_dimensions": ["NEIGHBORHOOD", "DISTRICT"],
    }

    with engine.begin() as conn:
        conn.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
            {"key": f"nss:animal:{SOURCE_DATASET}"},
        )
        current_batch = conn.execute(
            text("""
                SELECT batch_id FROM analytics_animal.pipeline_metadata_current
                WHERE source_dataset=:source FOR UPDATE
            """),
            {"source": SOURCE_DATASET},
        ).scalar_one_or_none()
        if current_batch == batch_id:
            return
        conn.execute(
            text("DELETE FROM analytics_animal.fato_esporo_historical WHERE source_dataset=:source"),
            {"source": SOURCE_DATASET},
        )
        if records:
            conn.execute(
                text("""
                    INSERT INTO analytics_animal.fato_esporo_historical
                      (source_dataset, geographic_level, geographic_basis,
                       notification_municipality_ibge, notification_date, ano, mes,
                       date_status, species_code, species_label, sex_code, sex_label,
                       castration_code, castration_label, age_band_code, age_band,
                       raw_breed, normalized_breed, raw_cnes, cnes_validation_status,
                       cases_total, batch_id)
                    VALUES
                      (:source_dataset, :geographic_level, :geographic_basis,
                       :notification_municipality_ibge, :notification_date, :year, :month,
                       :date_status, :species_code, :species_label, :sex_code, :sex_label,
                       :castration_code, :castration_label, :age_band_code, :age_band,
                       :raw_breed, :normalized_breed, :raw_cnes, :cnes_validation_status,
                       :cases_total, :batch_id)
                """),
                records,
            )
        conn.execute(
            text("""
                INSERT INTO analytics_animal.pipeline_metadata_history
                  (source_dataset, batch_id, source_extracted_at, published_at,
                   geographic_level, geographic_basis, total_cases, mapped_cases,
                   unknown_territory_cases, available_years, publication_fingerprint,
                   unknown_age_cases, unknown_date_cases, unknown_breed_cases,
                   unknown_species_cases, unknown_sex_cases, unknown_castration_cases,
                   unavailable_dimensions)
                VALUES
                  (:source_dataset, :batch_id, :source_extracted_at, :published_at,
                   :geographic_level, :geographic_basis, :total_cases, :mapped_cases,
                   :unknown_territory_cases, :available_years, :publication_fingerprint,
                   :unknown_age_cases, :unknown_date_cases, :unknown_breed_cases,
                   :unknown_species_cases, :unknown_sex_cases, :unknown_castration_cases,
                   :unavailable_dimensions)
                ON CONFLICT (source_dataset, batch_id) DO NOTHING
            """),
            metadata,
        )
        conn.execute(
            text("""
                INSERT INTO analytics_animal.pipeline_metadata_current
                  (source_dataset, batch_id, source_extracted_at, published_at,
                   geographic_level, geographic_basis, total_cases, mapped_cases,
                   unknown_territory_cases, available_years, publication_fingerprint,
                   unknown_age_cases, unknown_date_cases, unknown_breed_cases,
                   unknown_species_cases, unknown_sex_cases, unknown_castration_cases,
                   unavailable_dimensions)
                VALUES
                  (:source_dataset, :batch_id, :source_extracted_at, :published_at,
                   :geographic_level, :geographic_basis, :total_cases, :mapped_cases,
                   :unknown_territory_cases, :available_years, :publication_fingerprint,
                   :unknown_age_cases, :unknown_date_cases, :unknown_breed_cases,
                   :unknown_species_cases, :unknown_sex_cases, :unknown_castration_cases,
                   :unavailable_dimensions)
                ON CONFLICT (source_dataset) DO UPDATE SET
                  batch_id=EXCLUDED.batch_id, source_extracted_at=EXCLUDED.source_extracted_at,
                  published_at=EXCLUDED.published_at, geographic_level=EXCLUDED.geographic_level,
                  geographic_basis=EXCLUDED.geographic_basis, total_cases=EXCLUDED.total_cases,
                  mapped_cases=EXCLUDED.mapped_cases,
                  unknown_territory_cases=EXCLUDED.unknown_territory_cases,
                  available_years=EXCLUDED.available_years,
                  publication_fingerprint=EXCLUDED.publication_fingerprint,
                  unknown_age_cases=EXCLUDED.unknown_age_cases,
                  unknown_date_cases=EXCLUDED.unknown_date_cases,
                  unknown_breed_cases=EXCLUDED.unknown_breed_cases,
                  unknown_species_cases=EXCLUDED.unknown_species_cases,
                  unknown_sex_cases=EXCLUDED.unknown_sex_cases,
                  unknown_castration_cases=EXCLUDED.unknown_castration_cases,
                  unavailable_dimensions=EXCLUDED.unavailable_dimensions
            """),
            metadata,
        )
