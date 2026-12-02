import logging
import argparse

from pathlib import Path
from datetime import UTC, datetime

from .bronze import injestion_esporo
from .silver import transform_file
from .gold import transform_file as transform_gold_file
from .load import load_historical_gold_to_postgres

BASE_DIR = Path("/data")
logger = logging.getLogger(__name__)

def run(path: Path, *, engine=None):
    run_at = datetime.now(UTC)    

    bronze = injestion_esporo(path)
    logger.info("Bronze concluída: %s", bronze)
    
    silver = transform_file(bronze, run_at=run_at)
    logger.info("Silver concluída: %s", silver)
    gold = transform_gold_file(silver, run_at=run_at)
    logger.info("Gold histórica concluída: %s", gold)
    if engine is not None:
        import pandas as pd

        load_historical_gold_to_postgres(
            engine,
            pd.read_parquet(gold),
            run_at.strftime("%Y%m%dT%H%M%SZ"),
            source_extracted_at=run_at,
        )
        logger.info("Gold histórica publicada no PostgreSQL")
    return {"bronze": bronze, "silver": silver, "gold": gold}

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Pipeline Medallion ESPORO")
    parser.add_argument("--path", required=True)
    parser.add_argument("--load", action="store_true")
    args = parser.parse_args()
    try:
        if args.load:
            from ..load import get_engine

            engine = get_engine()
            try:
                run(args.path, engine=engine)
            finally:
                engine.dispose()
        else:
            run(args.path)
    except Exception:
        logger.exception("Falha na pipeline ESPORO")
        raise SystemExit(1) from None
 
if __name__ == "__main__":
    main()
