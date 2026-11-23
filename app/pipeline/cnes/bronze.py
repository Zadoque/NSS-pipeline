from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from zipfile import BadZipFile, ZipFile
from threading import Lock
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from ..atomic_io import write_json_atomic, write_parquet_atomic
from ..reference.ibge.models import MunicipalityCatalog, ResolutionStatus

BASE_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", "/data"))
_NATIONAL_CNES_LOCK = Lock()
_NATIONAL_CNES: pd.DataFrame | None = None
_CNES_ESTABLISHMENTS_DATASET = "cnes_estabelecimentos_cadastrados"
_MONTHS = {"jan": 1, "fev": 2, "mar": 3, "abr": 4, "mai": 5, "jun": 6,
           "jul": 7, "ago": 8, "set": 9, "out": 10, "nov": 11, "dez": 12}


def _latest_csv_resource(resources):
    candidates = []
    for resource in resources:
        if str(resource.format).upper() != "CSV":
            continue
        match = re.search(r"\b(20\d{2})\b", str(resource.name))
        if match:
            candidates.append((int(match.group(1)), resource))
    if not candidates:
        raise RuntimeError("PySUS CNES não encontrou recurso CSV de estabelecimentos")
    return max(candidates, key=lambda item: item[0])[1]


def _download_latest_cnes_csv() -> Path:
    try:
        from pysus import set_cache
        from pysus.api.client import PySUS
    except ImportError as error:
        raise RuntimeError("PySUS é obrigatório para a carga CNES") from error
    cache = BASE_DIR / "pysus"
    set_cache(cache)

    async def download() -> Path:
        async with PySUS(db_path=cache / "config.db") as client:
            saude = await client.get_saude()
            package = await saude.fetch_dataset(_CNES_ESTABLISHMENTS_DATASET)
            resource = _latest_csv_resource(package.resources)
            return await saude.download_resource(
                _CNES_ESTABLISHMENTS_DATASET,
                resource_id=resource.id,
                dest_dir=cache / "downloads" / "saude" / "cnes",
            )

    return asyncio.run(download())


def _latest_csv_name(names: list[str]) -> str:
    candidates = []
    for name in names:
        match = re.search(r"_(jan|fev|mar|abr|mai|jun|jul|ago|set|out|nov|dez)_(20\d{2})\.csv$", name, re.I)
        if match:
            candidates.append((int(match.group(2)), _MONTHS[match.group(1).lower()], name))
    if not candidates:
        raise RuntimeError("ZIP CNES sem CSV mensal de estabelecimentos")
    return max(candidates)[2]


def _normalize_code(value: object, width: int) -> str:
    """Normaliza códigos CNES/IBGE sem perder zeros à esquerda."""
    if pd.isna(value):
        return ""
    text = str(value).strip()
    if text.endswith(".0"):
        text = text[:-2]
    return text.zfill(width) if text.isdigit() else text


def _load_national_cnes() -> pd.DataFrame:
    """Baixa uma única cópia do cadastro nacional através do PySUS.

    O cache é compartilhado pelos workers da execução. Isso evita 5.571
    downloads e usa a mesma fotografia oficial para todos os municípios.
    """
    global _NATIONAL_CNES
    if _NATIONAL_CNES is not None:
        return _NATIONAL_CNES
    with _NATIONAL_CNES_LOCK:
        if _NATIONAL_CNES is not None:
            return _NATIONAL_CNES
        try:
            archive = _download_latest_cnes_csv()
            with ZipFile(archive) as bundle:
                csv_name = _latest_csv_name(bundle.namelist())
                with bundle.open(csv_name) as csv_file:
                    frame = pd.read_csv(
                        csv_file, sep=";", encoding="latin1", low_memory=False
                    )
        except (BadZipFile, OSError, StopIteration, ValueError, UnicodeError) as error:
            raise RuntimeError("não foi possível baixar ou ler o ZIP CNES pelo PySUS") from error
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            raise RuntimeError("PySUS CNES retornou um cadastro nacional vazio")
        rename = {
            "CO_CNES": "codigo_cnes",
            "CNES": "codigo_cnes",
            "CO_IBGE": "codigo_municipio",
            "IBGE": "codigo_municipio",
            "NO_RAZAO_SOCIAL": "nome_razao_social",
            "NOME_EMPRESARIAL": "nome_razao_social",
            "NO_FANTASIA": "nome_fantasia",
            "NOME_FANTASIA": "nome_fantasia",
            "TP_UNIDADE": "codigo_tipo_unidade",
            "TIPO_UNIDADE": "codigo_tipo_unidade",
            "NO_BAIRRO": "bairro_estabelecimento",
            "NU_LATITUDE": "latitude_estabelecimento_decimo_grau",
            "LATITUDE": "latitude_estabelecimento_decimo_grau",
            "NU_LONGITUDE": "longitude_estabelecimento_decimo_grau",
            "LONGITUDE": "longitude_estabelecimento_decimo_grau",
            "CO_CEP": "cep_estabelecimento",
            "CEP": "cep_estabelecimento",
            "NO_LOGRADOURO": "logradouro_estabelecimento",
            "LOGRADOURO": "logradouro_estabelecimento",
            "NU_ENDERECO": "numero_estabelecimento",
            "NUMERO": "numero_estabelecimento",
        }
        frame = frame.rename(columns=rename)
        required = {"codigo_cnes", "codigo_municipio"}
        missing = sorted(required - set(frame.columns))
        if missing:
            raise ValueError(f"cadastro CNES PySUS sem colunas obrigatórias: {missing}")
        frame["codigo_cnes"] = frame["codigo_cnes"].map(lambda value: _normalize_code(value, 7))
        frame["codigo_municipio"] = frame["codigo_municipio"].map(
            lambda value: _normalize_code(value, 6)
        )
        _NATIONAL_CNES = frame
        return frame


def fetch_estabelecimentos(
    codigo_municipio_7: str,
    limit: int = 10,
    *,
    catalog: MunicipalityCatalog | None = None,
) -> pd.DataFrame:
    if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
        raise ValueError("limit CNES deve ser um inteiro maior que zero")
    if catalog is not None:
        resolved = catalog.resolve(codigo_municipio_7)
        if resolved.status is not ResolutionStatus.VALID or resolved.municipality is None:
            raise ValueError(f"município CNES inválido no catálogo: {codigo_municipio_7}")
        codigo_municipio_7 = resolved.municipality.code7
        codigo_municipio_6 = resolved.municipality.code6
    else:
        if not isinstance(codigo_municipio_7, str) or not re.fullmatch(r"[0-9]{7}", codigo_municipio_7):
            raise ValueError("CNES exige código municipal IBGE de 7 dígitos")
        codigo_municipio_6 = codigo_municipio_7[:6]
    national = _load_national_cnes()
    return national.loc[national["codigo_municipio"] == codigo_municipio_6].copy()


def write_bronze_cnes(df: pd.DataFrame, municipio: str, run_at: datetime | None = None) -> Path:
    now = run_at or datetime.now(UTC)
    batch_id = now.strftime("%Y%m%dT%H%M%SZ")
    directory = (
        BASE_DIR / "bronze" / "cnes" / f"municipio={municipio}"
        / f"ingestion_date={now.date()}" / f"batch_id={batch_id}"
    )
    parquet = directory / "data.parquet"
    write_parquet_atomic(df, parquet)

    metadata = {
        "municipio": municipio,
        "batch_id": batch_id,
        "ingested_at": now.isoformat(),
        "rows": len(df),
        "columns": list(df.columns),
        "source": "PySUS SAUDE CNES",
    }
    write_json_atomic(metadata, directory / "metadata.json")
    return parquet


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Baixa estabelecimentos do CNES via API de Dados Abertos")
    parser.add_argument("--municipio", required=True, help="Código IBGE do município (7 dígitos)")
    args = parser.parse_args()

    df = fetch_estabelecimentos(args.municipio)
    if df.empty:
        raise RuntimeError("cadastro CNES PySUS retornou um DataFrame vazio")
    print(write_bronze_cnes(df, args.municipio))
