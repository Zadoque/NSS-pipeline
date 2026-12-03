import pandas as pd
import pytest
from sqlalchemy import create_engine

from app.pipeline.veterinary.clinical_gold import aggregate_eligible, extract_eligible, transform_file


def _records():
    return pd.DataFrame([
        {"source_record_id": "a", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 0, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": pd.Timestamp("2026-01-10"), "notification_municipality_ibge": "3301009", "municipality_ibge": "9999999", "neighborhood_id": "N-1", "clinic_id": "private", "submitted_by": 99},
        {"source_record_id": "b", "disease_code": "ESPORO", "species_code": 1, "sex_code": "F", "castration_code": 1, "age_band_code": 0, "breed_name": "SRD", "is_mixed_breed": True, "notification_date": None, "notification_municipality_ibge": None, "municipality_ibge": "3301009", "neighborhood_id": "should-disappear", "clinic_id": "private", "submitted_by": 99},
    ])


def test_clinical_gold_is_independent_sanitized_and_keeps_unknowns():
    result = aggregate_eligible(_records())
    assert result["cases_total"].sum() == 2
    assert set(result["source_dataset"]) == {"VET_WEB_VERIFIED"}
    assert set(result["age_band"]) == {"Não informado"}
    assert set(result["geographic_basis"]) == {"NOTIFICATION_MUNICIPALITY"}
    mapped = result[result["territory_basis"] == "NOTIFICATION_MUNICIPALITY"].iloc[0]
    assert mapped["municipality_ibge"] == "3301009"
    assert result["neighborhood_id"].isna().all()
    unknown = result[result["date_status"] == "UNKNOWN_DATE"].iloc[0]
    assert pd.isna(unknown["municipality_ibge"]) and pd.isna(unknown["neighborhood_id"])
    assert {"clinic_id", "submitted_by", "source_event_id"}.isdisjoint(result.columns)


def test_clinical_gold_rejects_duplicate_source_records():
    records = pd.concat([_records(), _records().iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError, match="duplicado"):
        aggregate_eligible(records)


def test_clinical_gold_writes_metadata(tmp_path, monkeypatch):
    from app.pipeline.veterinary import clinical_gold
    monkeypatch.setattr(clinical_gold, "BASE_DIR", tmp_path / "data")
    source = tmp_path / "eligible.parquet"
    _records().to_parquet(source)
    output = transform_file(source, pd.Timestamp("2026-11-21", tz="UTC").to_pydatetime())
    metadata = __import__("json").loads(output.with_name("metadata.json").read_text())
    assert metadata["gold_target"] == "clinical"
    assert metadata["cases_total"] == 2
    assert metadata["unknown_territory_rows"] == 1


def test_extract_reads_only_the_sanitized_eligibility_view():
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS veterinary")
        conn.exec_driver_sql("""
            CREATE TABLE veterinary.v_ingestion_eligible (
                source_record_id TEXT, disease_code TEXT, species_code INTEGER,
                sex_code TEXT, castration_code INTEGER, age_band_code INTEGER,
                breed_name TEXT, is_mixed_breed BOOLEAN, notification_date TEXT,
                notification_municipality_ibge TEXT, municipality_ibge TEXT,
                territory_basis TEXT, neighborhood_id TEXT,
                clinic_id TEXT, submitted_by INTEGER
            )
        """)
        conn.exec_driver_sql("INSERT INTO veterinary.v_ingestion_eligible VALUES ('a','ESPORO',1,'F',1,0,'SRD',1,'2026-01-10','3301009','9999999','ANIMAL_RESIDENCE_VERIFIED','N-1','private',99)")
        extracted = extract_eligible(conn)
    assert len(extracted) == 1
    assert {"clinic_id", "submitted_by"}.isdisjoint(extracted.columns)
