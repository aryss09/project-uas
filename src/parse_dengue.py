"""Parser and normalizer for OpenDengue CSV and source case-definition metadata."""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import OPENDENGUE_CSV_PATH, OPENDENGUE_SOURCEDATA_PATH, resolve_path

# Peta normalisasi nama provinsi mentah (termasuk nama terpotong seperti "KALIMANTAN SELATA") ke kode kanonik
PROVINCE_NAME_MAP: dict[str, tuple[str, str]] = {
    "ACEH": ("ID-AC", "Aceh"),
    "BABEL": ("ID-BB", "Kepulauan Bangka Belitung"),
    "BALI": ("ID-BA", "Bali"),
    "BANTEN": ("ID-BT", "Banten"),
    "BENGKULU": ("ID-BE", "Bengkulu"),
    "D.I YOGYA": ("ID-YO", "DI Yogyakarta"),
    "DKI JAKARTA": ("ID-JK", "DKI Jakarta"),
    "GORONTALO": ("ID-GO", "Gorontalo"),
    "JAMBI": ("ID-JA", "Jambi"),
    "JAWA BARAT": ("ID-JB", "Jawa Barat"),
    "JAWA TENGAH": ("ID-JT", "Jawa Tengah"),
    "JAWA TIMUR": ("ID-JI", "Jawa Timur"),
    "KALIMANTAN BARAT": ("ID-KB", "Kalimantan Barat"),
    "KALIMANTAN SELATA": ("ID-KS", "Kalimantan Selatan"),
    "KALIMANTAN SELATAN": ("ID-KS", "Kalimantan Selatan"),
    "KALIMANTAN TENGAH": ("ID-KT", "Kalimantan Tengah"),
    "KALIMANTAN TIMUR": ("ID-KI", "Kalimantan Timur"),
    "KALIMANTAN UTARA": ("ID-KU", "Kalimantan Utara"),
    "KEPULAUAN RIAU": ("ID-KR", "Kepulauan Riau"),
    "LAMPUNG": ("ID-LA", "Lampung"),
    "MALUKU": ("ID-MA", "Maluku"),
    "MALUKU UTARA": ("ID-MU", "Maluku Utara"),
    "NUSA TENGGARA BARAT": ("ID-NB", "Nusa Tenggara Barat"),
    "NUSA TENGGARA TIMUR": ("ID-NT", "Nusa Tenggara Timur"),
    "PAPUA": ("ID-PA", "Papua"),
    "PAPUA BARAT": ("ID-PB", "Papua Barat"),
    "PAPUA BARAT DAYA": ("ID-PD", "Papua Barat Daya"),
    "PAPUA PEGUNUNGAN": ("ID-PE", "Papua Pegunungan"),
    "PAPUA SELATAN": ("ID-PS", "Papua Selatan"),
    "PAPUA TENGAH": ("ID-PT", "Papua Tengah"),
    "RIAU": ("ID-RI", "Riau"),
    "SULAWESI BARAT": ("ID-SR", "Sulawesi Barat"),
    "SULAWESI SELATA": ("ID-SN", "Sulawesi Selatan"),
    "SULAWESI SELATAN": ("ID-SN", "Sulawesi Selatan"),
    "SULAWESI TENGAH": ("ID-ST", "Sulawesi Tengah"),
    "SULAWESI TENGGARA": ("ID-SG", "Sulawesi Tenggara"),
    "SULAWESI UTARA": ("ID-SA", "Sulawesi Utara"),
    "SUMATERA BARAT": ("ID-SB", "Sumatera Barat"),
    "SUMATERA SELATA": ("ID-SS", "Sumatera Selatan"),
    "SUMATERA SELATAN": ("ID-SS", "Sumatera Selatan"),
    "SUMATERA UTARA": ("ID-SU", "Sumatera Utara"),
}


def normalize_province(raw_name: Any, raw_code: Any = None) -> tuple[str, str]:
    """Normalize OpenDengue adm_1_name into canonical (province_code, province_name)."""
    fallback_code = str(raw_code).strip() if pd.notna(raw_code) else "ID-00"
    if pd.isna(raw_name):
        return fallback_code, "Indonesia (National)"
    cleaned = re.sub(r"\s+", " ", str(raw_name).strip()).upper()
    return PROVINCE_NAME_MAP.get(cleaned, (fallback_code if pd.notna(raw_code) else "UNKNOWN", cleaned.title()))


def normalize_month(calendar_start_date: Any, calendar_end_date: Any = None) -> str | None:
    """Normalize calendar dates to YYYY-MM when both dates fall in the same month."""
    if pd.isna(calendar_start_date) or len(start_str := str(calendar_start_date).strip()) < 7:
        return None
    ym_start = start_str[:7]
    # Tolak rentang lintas bulan (mis. data tahunan 2023-01..2023-12) agar tidak terhitung sebagai data bulanan
    if pd.notna(calendar_end_date) and len(end_str := str(calendar_end_date).strip()) >= 7 and end_str[:7] != ym_start:
        return None
    return ym_start


def classify_case_definition(raw_text: Any, standardised: Any = None) -> tuple[str, str, str]:
    """Normalize case-definition text and classify clinical vs mixed-total definitions."""
    if pd.isna(raw_text) or not str(raw_text).strip():
        return ("" if pd.isna(standardised) else str(standardised).strip()), "unknown", "needs_review"

    normalized = re.sub(r"\s+", " ", str(raw_text).strip())
    lowered = normalized.lower()
    # Klasifikasi definisi kasus berbasis aturan kata kunci agar DBD klinis tidak tercampur total dengue
    if any(t in lowered for t in ("dhf", "hemorrhagic", "haemorrhagic", "dbd", "dss")):
        return normalized, "dhf_clinical", "verified"
    if any(t in lowered for t in ("total", "reported number of dengue", "number of dengue cases")):
        return normalized, "total_dengue_mixed", "needs_review"
    if lowered == "dengue":
        return normalized, "dengue_unspecified", "needs_review"
    return normalized, "other_dengue", "needs_review"


# Simpan hasil pembacaan CSV + merge metadata di memori proses agar 120 job tidak baca file berulang
@lru_cache(maxsize=4)
def _load_opendengue_cached(csv_abs: str, sourcedata_abs: str) -> pd.DataFrame:
    df = pd.read_csv(csv_abs, low_memory=False)
    src = pd.read_csv(sourcedata_abs, low_memory=False)
    src_cols = [c for c in ("UUID", "source_cat", "case_definition_original", "metadata_description") if c in src.columns]
    merged = df.merge(src[src_cols].drop_duplicates("UUID"), on="UUID", how="left")
    if merged.empty:
        merged["province_code"] = pd.Series(dtype="object")
        merged["province_name"] = pd.Series(dtype="object")
        merged["month"] = pd.Series(dtype="object")
    else:
        merged["province_code"], merged["province_name"] = zip(
            *(normalize_province(n, c) for n, c in zip(merged["adm_1_name"], merged["RNE_iso_code"]))
        )
        merged["month"] = [normalize_month(s, e) for s, e in zip(merged["calendar_start_date"], merged["calendar_end_date"])]
    return merged


def load_opendengue_dataframe(
    csv_path: str | Path = OPENDENGUE_CSV_PATH,
    sourcedata_path: str | Path = OPENDENGUE_SOURCEDATA_PATH,
) -> pd.DataFrame:
    """Load normalized OpenDengue dataframe for audit or extraction."""
    return _load_opendengue_cached(
        str(resolve_path(csv_path).resolve()),
        str(resolve_path(sourcedata_path).resolve()),
    ).copy()


def extract_dengue_record(
    province_code: str,
    month: str,
    batch_id: str | None = None,
    csv_path: str | Path = OPENDENGUE_CSV_PATH,
    sourcedata_path: str | Path = OPENDENGUE_SOURCEDATA_PATH,
) -> dict[str, Any]:
    """Extract and transform a single province-month OpenDengue record for staging."""
    df = _load_opendengue_cached(
        str(resolve_path(csv_path).resolve()),
        str(resolve_path(sourcedata_path).resolve()),
    )
    matches = df.loc[
        (df["S_res"] == "Admin1")
        & (df["T_res"] == "Month")
        & (df["province_code"] == province_code)
        & (df["month"] == month)
    ]
    if matches.empty:
        raise ValueError(f"OpenDengue record not found for {province_code} {month}")
    if len(matches) > 1:
        # Cegah duplikasi diam-diam jika ada lebih dari satu sumber untuk provinsi-bulan yang sama
        raise ValueError(f"Multiple OpenDengue records ({len(matches)}) found for {province_code} {month}")

    row = matches.iloc[0]
    raw_cases = row["dengue_total"]
    raw_def = row.get("case_definition_original")
    def_raw, def_cat, review_status = classify_case_definition(
        row.get("case_definition_standardised") if pd.isna(raw_def) else raw_def,
        row.get("case_definition_standardised"),
    )
    source_cat, uuid = row.get("source_cat"), row.get("UUID")
    return {
        "province_code": str(row["province_code"]),
        "province_name": str(row["province_name"]),
        "month": str(row["month"]),
        "dengue_cases": None if pd.isna(raw_cases) else int(round(float(raw_cases))),
        "source_name": (f"{source_cat}:{uuid}" if pd.notna(source_cat) else str(uuid))[:100],
        "case_definition_raw": def_raw,
        "case_definition_category": def_cat,
        "review_status": review_status,
        "batch_id": batch_id or f"batch-{month}-{province_code}",
    }
