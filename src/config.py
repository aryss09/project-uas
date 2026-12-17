"""Shared configuration for ETL Dengue & Cuaca pipeline."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
# Muat kredensial lokal dari file .env di folder utama proyek
load_dotenv(BASE_DIR / ".env")

DATA_DIR = BASE_DIR / "data"
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_PROCESSED_DIR = DATA_DIR / "processed"
RESULTS_DIR = BASE_DIR / "results"

OPENDENGUE_CSV_PATH = DATA_RAW_DIR / "opendengue" / "opendengue_indonesia.csv"
OPENDENGUE_SOURCEDATA_PATH = DATA_RAW_DIR / "opendengue" / "sourcedata_indonesia.csv"
OPENMETEO_DIR = DATA_RAW_DIR / "openmeteo"
BENCHMARK_CSV_PATH = RESULTS_DIR / "benchmark.csv"

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

# Topologi RabbitMQ: satu topic exchange dengan 2 antrean berbeda per jenis sumber data
EXCHANGE_NAME = "etl.jobs"
EXCHANGE_TYPE = "topic"
DENGUE_QUEUE = "q.dengue"
WEATHER_QUEUE = "q.weather"
DENGUE_ROUTING_KEY = "extract.dengue"
WEATHER_ROUTING_KEY = "extract.weather"

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "etl_dengue")
MYSQL_USER = os.getenv("MYSQL_USER", "etl_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "etl_password")

# 5 provinsi target beserta titik koordinat referensi ibu kota provinsi untuk data cuaca Open-Meteo
PROVINCES: dict[str, dict[str, Any]] = {
    "ID-JI": {"province_name": "Jawa Timur", "latitude": -7.2575, "longitude": 112.7521},
    "ID-JK": {"province_name": "DKI Jakarta", "latitude": -6.2088, "longitude": 106.8456},
    "ID-JB": {"province_name": "Jawa Barat", "latitude": -6.9175, "longitude": 107.6191},
    "ID-JT": {"province_name": "Jawa Tengah", "latitude": -6.9667, "longitude": 110.4167},
    "ID-BA": {"province_name": "Bali", "latitude": -8.6705, "longitude": 115.2126},
}

# Periode target 24 bulan (2022-2023) sesuai proposal; dipilih karena 2024 di OpenDengue belum penuh setahun
DEFAULT_MONTHS: list[str] = [f"{y}-{m:02d}" for y in (2022, 2023) for m in range(1, 13)]
DEMO_PROVINCE_CODE = "ID-JI"
DEMO_MONTH = "2023-01"


def resolve_path(path: str | Path) -> Path:
    """Resolve relative paths against the repository root."""
    p = Path(path)
    return p if p.is_absolute() else BASE_DIR / p


def relative_repo_path(path: Path) -> str:
    """Return POSIX path relative to repo root for portable job payloads."""
    try:
        return path.resolve().relative_to(BASE_DIR.resolve()).as_posix()
    except ValueError:
        return str(path)


def build_batch(province_code: str, month: str) -> dict[str, Any]:
    """Build a single batch specification with dengue and weather job payloads."""
    if province_code not in PROVINCES:
        raise ValueError(f"Unsupported province_code: {province_code}")
    prov = PROVINCES[province_code]
    base = {
        "batch_id": f"batch-{month}-{province_code}",
        "province_code": province_code,
        "province_name": prov["province_name"],
        "month": month,
    }
    # Satu batch selalu menghasilkan 2 job ringan (hanya metadata & path file, bukan isi datanya)
    return {
        **base,
        "dengue_job": {
            **base,
            "job_id": f"job-{month}-{province_code}-dengue",
            "source": "opendengue",
            "task": "extract_dengue",
            "input_path": relative_repo_path(OPENDENGUE_CSV_PATH),
        },
        "weather_job": {
            **base,
            "job_id": f"job-{month}-{province_code}-weather",
            "source": "openmeteo",
            "task": "extract_weather",
            "latitude": prov["latitude"],
            "longitude": prov["longitude"],
            "input_path": relative_repo_path(OPENMETEO_DIR / f"{province_code}_{month}.json"),
        },
    }


def build_batches(
    province_codes: list[str] | None = None,
    months: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Build ordered list of province-month batch specifications."""
    return [
        build_batch(code, m)
        for code in (province_codes or PROVINCES)
        for m in (months or DEFAULT_MONTHS)
    ]
