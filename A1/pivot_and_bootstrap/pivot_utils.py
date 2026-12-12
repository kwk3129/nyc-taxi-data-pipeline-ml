# pivot_utils.py
from __future__ import annotations
import logging
import re
from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Tuple, List
import pandas as pd

logger = logging.getLogger(__name__)

HOUR_COLS: List[str] = [f"hour_{h}" for h in range(24)]

# helpers
class ColumnNotFoundError(ValueError):
    """Raised when a required column cannot be detected."""

class AmbiguousColumnError(ValueError):
    """Raised when multiple columns match equally well and cannot be resolved."""

def _normalize_cols(cols: Iterable[str]) -> Dict[str, str]:
    """
    Map lowercase column name -> original column name.
    If there are case-collisions (rare), last one wins.
    """
    out: Dict[str, str] = {}
    for c in cols:
        out[str(c).lower()] = str(c)
    return out

# Core Utilities
def find_pickup_datetime_col(df: pd.DataFrame) -> str:
    """
    Detect the pickup datetime column (case-insensitive) from common TLC variants.
    Returns the original column name.
    """
    col_map = _normalize_cols(df.columns)
    lowered = set(col_map.keys())

    priority = [
        "pickup_datetime",
        "tpep_pickup_datetime",  # yellow
        "lpep_pickup_datetime",  # green
    ]
    for key in priority:
        if key in lowered:
            return col_map[key]

    candidates = []
    for lc in lowered:
        if "pickup" in lc and ("datetime" in lc or lc.endswith("time") or "_time" in lc):
            candidates.append(lc)

    if not candidates:
        raise ColumnNotFoundError(
            "Could not find pickup datetime column. "
            f"Columns seen: {list(df.columns)[:50]}"
        )
    
    if len(candidates)>1:
        originals = [col_map[c] for c in candidates]
        raise AmbiguousColumnError(f"Ambiguous columns: {originals}")
    
    return col_map[candidates[0]]


def find_pickup_location_col(df: pd.DataFrame) -> str:
    """
    Detect the pickup location column (case-insensitive) from common TLC variants.
    Returns the original column name.
    """
    col_map = _normalize_cols(df.columns)
    lowered = set(col_map.keys())

    exact = [
        "pulocationid",
        "pu_location_id",
        "pickup_location_id",
        "pickup_location",
        "pickup_place",
        "pickup_loc",
    ]
    for key in exact:
        if key in lowered:
            return col_map[key]

    if "pulocationid" in lowered:
        return col_map["pulocationid"]

    candidates = []
    for lc in lowered:
        if ("pickup" in lc or lc.startswith("pu")) and (
            "location" in lc or "zone" in lc or lc.endswith("id")
        ):
            candidates.append(lc)

    if not candidates:
        raise ColumnNotFoundError(
            "Could not find pickup location column. "
            f"Columns seen: {list(df.columns)[:50]}"
        )

    if len(candidates)>1:
        originals = [col_map[c] for c in candidates]
        raise AmbiguousColumnError(f"Ambiguous columns: {originals}")
    
    return col_map[candidates[0]]


def infer_taxi_type_from_path(file_path: str) -> Optional[str]:
    """
    Infer taxi type from a file path/name. Returns one of:
    'yellow', 'green', 'fhv', 'fhvhv' (high volume), or None if unknown.
    """
    p = file_path.lower()

    if "fhvhv" in p or "hvfhv" in p or "high_volume" in p or "high-volume" in p:
        return "fhvhv"
    if re.search(r"(^|[^a-z])fhv([^a-z]|$)", p):
        return "fhv"
    if "yellow" in p:
        return "yellow"
    if "green" in p:
        return "green"
    return None


def infer_month_from_path(file_path: str) -> Optional[Tuple[int, int]]:
    """
    Infer (year, month) from a path string using patterns like:
      - ...2023-01...
      - ...2023_01...
      - ...202301...
      - ...year=2023/month=01...
    Returns None if not inferrable.
    """
    p = file_path.lower()

    m = re.search(r"year=(\d{4})[\/\\].*month=(\d{1,2})", p)
    if m:
        y = int(m.group(1))
        mo = int(m.group(2))
        if 1 <= mo <= 12:
            return y, mo

    m = re.search(r"(20\d{2})[-_](0[1-9]|1[0-2])", p)
    if m:
        return int(m.group(1)), int(m.group(2))

    m = re.search(r"(^|[^0-9])(20\d{2})(0[1-9]|1[0-2])([^0-9]|$)", p)
    if m:
        return int(m.group(2)), int(m.group(3))

    return None


def pivot_counts_date_taxi_type_location(pdf: pd.DataFrame) -> pd.DataFrame:
    """
    Trip-level -> wide hourly counts.

    Output: DataFrame indexed by (taxi_type, date, pickup_place) with columns:
      hour_0, ..., hour_23 (int64), missing hours filled with 0.

    Dataframe Requirements:
      - taxi_type column exists
      - pickup datetime + pickup location columns are detected
    """
    if "taxi_type" not in pdf.columns:
        raise ColumnNotFoundError(
            "Input df must contain a 'taxi_type' column before pivoting."
        )

    dt_col = find_pickup_datetime_col(pdf)
    loc_col = find_pickup_location_col(pdf)

    dt = pd.to_datetime(pdf[dt_col], errors="coerce")
    bad_dt = int(dt.isna().sum())

    pickup_place = pdf[loc_col]
    bad_loc = int(pickup_place.isna().sum())

    if bad_dt > 0 or bad_loc > 0:
        logger.info(
            "Dropping rows with invalid pickup datetime or location: bad_dt=%d bad_loc=%d",
            bad_dt, bad_loc
        )

    df = pd.DataFrame({
        "taxi_type": pdf["taxi_type"].astype(str),
        "pickup_place": pickup_place,
        "pickup_dt": dt,
    }).dropna(subset=["pickup_dt", "pickup_place"])

    df["date"] = df["pickup_dt"].dt.date
    df["hour"] = df["pickup_dt"].dt.hour.astype("int64")

    g = (
        df.groupby(["taxi_type", "date", "pickup_place", "hour"], dropna=False)
          .size()
          .rename("count")
          .reset_index()
    )

    wide = (
        g.pivot_table(
            index=["taxi_type", "date", "pickup_place"],
            columns="hour",
            values="count",
            fill_value=0,
            aggfunc="sum",
        )
    )

    wide = wide.reindex(columns=list(range(24)), fill_value=0)

    wide.columns = [f"hour_{int(h)}" for h in wide.columns]
    wide = wide.astype("int64").sort_index()

    return wide


@dataclass(frozen=True)
class CleanupStats:
    min_rides: int
    n_input_rows: int
    n_output_rows: int
    n_dropped_rows: int
    dropped_rides_total: int

def cleanup_low_count_rows(df: pd.DataFrame, min_rides: int = 50) -> Tuple[pd.DataFrame, CleanupStats]:
    """
    Discard rows where sum(hour_0..hour_23) < min_rides.

    Returns:
      (filtered_df, stats)
    """
    missing = [c for c in HOUR_COLS if c not in df.columns]
    if missing:
        raise ColumnNotFoundError(
            f"cleanup_low_count_rows expected all hour columns {HOUR_COLS}. Missing: {missing}"
        )

    n_in = int(len(df))
    totals = df[HOUR_COLS].sum(axis=1)
    keep = totals >= min_rides
    out = df.loc[keep].copy()

    n_out = int(len(out))
    n_drop = n_in - n_out
    dropped_rides_total = int(totals.loc[~keep].sum()) if n_drop > 0 else 0

    stats = CleanupStats(
        min_rides=min_rides,
        n_input_rows=n_in,
        n_output_rows=n_out,
        n_dropped_rows=n_drop,
        dropped_rides_total=dropped_rides_total,
    )
    return out, stats