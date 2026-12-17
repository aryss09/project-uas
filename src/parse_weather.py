"""Parser and monthly aggregator for Open-Meteo hourly JSON snapshots."""

from __future__ import annotations

import calendar
import json
import math
from pathlib import Path
from typing import Any

from src.config import OPENMETEO_DIR, PROVINCES, resolve_path


def _is_finite_num(value: Any) -> bool:
    # Pastikan bukan boolean/NaN/Inf sehingga nilai hilang tidak pernah dianggap angka 0
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def parse_weather_json(
    input_path: str | Path,
    province_code: str,
    province_name: str,
    month: str,
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Read Open-Meteo hourly JSON, validate array lengths, and aggregate to monthly metrics."""
    file_path = resolve_path(input_path)
    with file_path.open("r", encoding="utf-8") as f:
        raw = json.load(f)
    hourly = raw.get("hourly")
    if not isinstance(hourly, dict):
        raise ValueError(f"Missing 'hourly' object in {file_path}")

    units = raw.get("hourly_units")
    if isinstance(units, dict):
        expected_units = {"temperature_2m": "°C", "relative_humidity_2m": "%", "precipitation": "mm"}
        for key, expected in expected_units.items():
            if key in units and units[key] != expected:
                raise ValueError(f"Unexpected unit for {key} in {file_path}: {units[key]!r} != {expected!r}")

    times, temps, hums, precs = (hourly.get(k, []) for k in ("time", "temperature_2m", "relative_humidity_2m", "precipitation"))
    if not all(isinstance(arr, list) for arr in (times, temps, hums, precs)):
        raise ValueError(f"Invalid hourly array type in {file_path}")
    if len({len(times), len(temps), len(hums), len(precs)}) != 1:
        raise ValueError(f"Mismatched hourly array lengths in {file_path}")

    valid_temps, valid_hums, valid_precs = [], [], []
    valid_hour_count = 0
    for t, temp, hum, prec in zip(times, temps, hums, precs):
        if not isinstance(t, str) or not t.startswith(month):
            continue
        t_ok, h_ok, p_ok = _is_finite_num(temp), _is_finite_num(hum), _is_finite_num(prec)
        if t_ok:
            valid_temps.append(float(temp))
        if h_ok:
            valid_hums.append(float(hum))
        if p_ok:
            valid_precs.append(float(prec))
        valid_hour_count += int(t_ok and h_ok and p_ok)

    # Hitung jumlah jam seharusnya pada bulan terkait (672/696/720/744 jam) untuk menilai kelengkapan data
    expected_hours = calendar.monthrange(*map(int, month.split("-")))[1] * 24
    quality_status = "missing" if valid_hour_count == 0 else ("incomplete" if valid_hour_count < expected_hours else "complete")
    return {
        "province_code": province_code,
        "province_name": province_name,
        "month": month,
        # Suhu & kelembapan diringkas dengan rata-rata (mean), presipitasi dijumlahkan (sum) sebagai akumulasi bulanan
        "avg_temperature": round(sum(valid_temps) / len(valid_temps), 2) if valid_temps else None,
        "avg_humidity": round(sum(valid_hums) / len(valid_hums), 2) if valid_hums else None,
        "total_precipitation": round(sum(valid_precs), 2) if valid_precs else None,
        "valid_hour_count": valid_hour_count,
        "weather_quality_status": quality_status,
        "batch_id": batch_id or f"batch-{month}-{province_code}",
    }


def extract_weather_record(
    province_code: str,
    month: str,
    batch_id: str | None = None,
    input_path: str | Path | None = None,
) -> dict[str, Any]:
    """Convenience wrapper resolving province_name and default file path from config."""
    if province_code not in PROVINCES:
        raise ValueError(f"Unsupported province_code: {province_code}")
    return parse_weather_json(
        input_path=input_path or (OPENMETEO_DIR / f"{province_code}_{month}.json"),
        province_code=province_code,
        province_name=PROVINCES[province_code]["province_name"],
        month=month,
        batch_id=batch_id,
    )
