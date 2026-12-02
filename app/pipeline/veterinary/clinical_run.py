"""Run one validated clinical-notification snapshot publication."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime

import pandas as pd
from sqlalchemy import create_engine

from ..load import get_engine
from .clinical_gold import load_clinical_gold_to_postgres, transform_from_database

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    source_url = os.environ.get("VETERINARY_SOURCE_DATABASE_URL")
    if not source_url:
        raise SystemExit("VETERINARY_SOURCE_DATABASE_URL não definida")

    run_at = datetime.now(UTC)
    source_engine = create_engine(source_url)
    target_engine = None
    batch_id = run_at.strftime("%Y%m%d%H%M%S%f")
    try:
        target_engine = get_engine()
        artifact = transform_from_database(source_engine, run_at)
        gold = pd.read_parquet(artifact)
        load_clinical_gold_to_postgres(
            target_engine, gold, batch_id, source_extracted_at=run_at
        )
        logger.info(
            "Gold clínica publicada: batch_id=%s cases=%s",
            batch_id,
            int(gold["cases_total"].sum()) if not gold.empty else 0,
        )
    except Exception:
        logger.exception("Falha na publicação da Gold clínica")
        raise SystemExit(1) from None
    finally:
        source_engine.dispose()
        if target_engine is not None:
            target_engine.dispose()


if __name__ == "__main__":
    main()
