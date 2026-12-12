from __future__ import annotations

import argparse
import logging
import time
import resource
from dataclasses import dataclass
from multiprocessing import Pool
from pathlib import Path
from typing import Optional, Dict, Tuple, List

import pandas as pd
import pyarrow.parquet as pq
from tqdm import tqdm

from pivot_utils import (
    cleanup_low_count_rows,
    infer_taxi_type_from_path,
    infer_month_from_path,
    find_pickup_datetime_col,
    find_pickup_location_col,
)
from s3_utils import discover_parquet_files, is_s3_path, get_filesystem
from partition_optimization import find_optimal_partition_size, parse_size


@dataclass(frozen=True)
class SchemaDecision:
    dt_col: str
    loc_col: str

_global_schema_map = None  # type: Optional[Dict[str, SchemaDecision]]


def infer_schema_decision_from_parquet(file_path: str) -> SchemaDecision:
    fs = get_filesystem(file_path) if is_s3_path(file_path) else None
    if fs is None:
        pf = pq.ParquetFile(file_path)
        cols = list(pf.schema.names)
    else:
        fh = fs.open(file_path.replace("s3://", ""), "rb")
        try:
            pf = pq.ParquetFile(fh)
            cols = list(pf.schema.names)
        finally:
            fh.close()

    dummy = pd.DataFrame(columns=cols)
    dt_col = find_pickup_datetime_col(dummy)
    loc_col = find_pickup_location_col(dummy)
    return SchemaDecision(dt_col=dt_col, loc_col=loc_col)


def build_schema_map(files: List[str]) -> Dict[str, SchemaDecision]:
    schema_map: Dict[str, SchemaDecision] = {}
    for f in files:
        try:
            schema_map[f] = infer_schema_decision_from_parquet(f)
        except Exception as e:
            logger.warning("Skipping schema for %s: %s", f, e)
    return schema_map


logger = logging.getLogger(__name__)

HOUR_COLS = [f"hour_{h}" for h in range(24)]

# Global variables for multiprocessing
_global_min_rides = 50
_global_partition_size = None


@dataclass
class FileResult:
    file_path: str
    intermediate_path: Optional[str]
    taxi_type: str
    year: Optional[int]
    month: Optional[int]

    input_rows: int
    bad_dt_rows: int
    bad_loc_rows: int
    month_mismatch_rows: int

    pivot_rows: int
    dropped_low_count_rows: int
    cleaned_rows: int

    max_rss_kb: int


def _ru_maxrss_kb() -> int:
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)

def process_single_file(
    file_path: str,
    output_dir: str,
    min_rides: int = 50,
    partition_size: Optional[int] = None,
    schema_decision: Optional[SchemaDecision] = None
) -> FileResult:
    """Process one Parquet file into an intermediate pivoted table."""
    t0 = time.perf_counter()

    taxi_type = infer_taxi_type_from_path(file_path) or "unknown"
    ym = infer_month_from_path(file_path)
    exp_year, exp_month = (ym[0], ym[1]) if ym else (None, None)

    fs = get_filesystem(file_path) if is_s3_path(file_path) else None

    def _open_parquetfile():
        if fs is None:
            return pq.ParquetFile(file_path), None
        fh = fs.open(file_path.replace("s3://", ""), "rb")
        return pq.ParquetFile(fh), fh

    input_rows = 0
    bad_dt_total = 0
    bad_loc_total = 0
    mismatch_total = 0

    pivot_rows = 0
    dropped_low = 0
    cleaned_rows = 0

    intermediate_path: Optional[str] = None

    pf, fh = _open_parquetfile()
    try:
        if pf.metadata is not None:
            input_rows = int(pf.metadata.num_rows)




        schema_cols = list(pf.schema.names)
        if schema_decision is not None:
            dt_col = schema_decision.dt_col
            loc_col = schema_decision.loc_col
        else:
            dummy = pd.DataFrame(columns=schema_cols)
            dt_col = find_pickup_datetime_col(dummy)
            loc_col = find_pickup_location_col(dummy)


        rg_sizes = [pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups)]
        chunks: List[List[int]] = []
        cur: List[int] = []
        cur_bytes = 0
        limit_bytes = partition_size

        for i, b in enumerate(rg_sizes):
            if limit_bytes is not None and cur and (cur_bytes + b > limit_bytes):
                chunks.append(cur)
                cur = [i]
                cur_bytes = b
            else:
                cur.append(i)
                cur_bytes += b
        if cur:
            chunks.append(cur)

        accum = None

        for rg_ids in chunks:
            table = pf.read_row_groups(rg_ids, columns=[dt_col, loc_col])
            bdf = table.to_pandas()

            # common schema: canonical names
            bdf = bdf.rename(columns={dt_col: "pickup_datetime", loc_col: "pickup_location"})

            dt = pd.to_datetime(bdf["pickup_datetime"], errors="coerce")
            loc = bdf["pickup_location"]
            
            bad_dt = dt.isna()
            bad_loc = loc.isna()
            bad_dt_total += int(bad_dt.sum())
            bad_loc_total += int(bad_loc.sum())

            ok = (~bad_dt) & (~bad_loc)

            if exp_year is not None and exp_month is not None:
                mismatch = ok & ((dt.dt.year != exp_year) | (dt.dt.month != exp_month))
                mismatch_total += int(mismatch.sum())
                ok = ok & (~mismatch)

            if not ok.any():
                continue

            tmp = pd.DataFrame(
                {
                    "date": dt[ok].dt.date,
                    "pickup_place": loc[ok],
                    "hour": dt[ok].dt.hour.astype("int64"),
                }
            )

            g = tmp.groupby(["date", "pickup_place", "hour"]).size()
            wide = g.unstack(fill_value=0)
            wide = wide.reindex(columns=list(range(24)), fill_value=0).astype("int64")

            accum = wide if accum is None else accum.add(wide, fill_value=0).astype("int64")

        if accum is None:
            return FileResult(
                file_path=file_path,
                intermediate_path=None,
                taxi_type=taxi_type,
                year=exp_year,
                month=exp_month,
                input_rows=input_rows,
                bad_dt_rows=bad_dt_total,
                bad_loc_rows=bad_loc_total,
                month_mismatch_rows=mismatch_total,
                pivot_rows=0,
                dropped_low_count_rows=0,
                cleaned_rows=0,
                max_rss_kb=_ru_maxrss_kb(),
            )

        out = accum.reset_index()
        out.insert(0, "taxi_type", taxi_type)
        out.columns = ["taxi_type", "date", "pickup_place"] + HOUR_COLS
        pivot_rows = int(len(out))

        cleaned, stats = cleanup_low_count_rows(out, min_rides=min_rides)
        dropped_low = int(stats.n_dropped_rows)
        cleaned_rows = int(len(cleaned))

        if exp_year is not None and exp_month is not None:
            cleaned["year"] = int(exp_year)
            cleaned["month"] = int(exp_month)
        else:
            dt2 = pd.to_datetime(cleaned["date"], errors="coerce")
            cleaned["year"] = dt2.dt.year
            cleaned["month"] = dt2.dt.month

        Path(output_dir).mkdir(parents=True, exist_ok=True)
        out_name = Path(file_path).stem + "_intermediate.parquet"
        intermediate_path = str(Path(output_dir) / out_name)
        cleaned.to_parquet(intermediate_path, index=False)

        dt_s = time.perf_counter() - t0
        logger.info(
            "Processed %s in %.2fs | input=%d bad_dt=%d bad_loc=%d mismatch=%d pivot=%d cleaned=%d",
            file_path,
            dt_s,
            input_rows,
            bad_dt_total,
            bad_loc_total,
            mismatch_total,
            pivot_rows,
            cleaned_rows,
        )

        return FileResult(
            file_path=file_path,
            intermediate_path=intermediate_path,
            taxi_type=taxi_type,
            year=exp_year,
            month=exp_month,
            input_rows=input_rows,
            bad_dt_rows=bad_dt_total,
            bad_loc_rows=bad_loc_total,
            month_mismatch_rows=mismatch_total,
            pivot_rows=pivot_rows,
            dropped_low_count_rows=dropped_low,
            cleaned_rows=cleaned_rows,
            max_rss_kb=_ru_maxrss_kb(),
        )

    finally:
        if fh is not None:
            fh.close()


def process_file_task(arg_tuple):
    """Wrapper for multiprocessing - must be at module level."""
    file_path, out_dir = arg_tuple
    try:
        dec = _global_schema_map.get(file_path) if _global_schema_map else None
        return process_single_file(
            file_path=file_path,
            output_dir=out_dir,
            min_rides=_global_min_rides,
            partition_size=_global_partition_size,
            schema_decision=dec,
        )
    except Exception as e:
        logger.error(f"Skipping {file_path}: {e}")
        return None


def combine_intermediates_incremental(intermediate_files: List[str]) -> pd.DataFrame:
    """Incrementally aggregate intermediates into one wide table."""
    accum = None

    for f in intermediate_files:
        df = pd.read_parquet(f, columns=["taxi_type", "date", "pickup_place"] + HOUR_COLS)
        g = df.groupby(["taxi_type", "date", "pickup_place"], dropna=False)[HOUR_COLS].sum()
        accum = g if accum is None else accum.add(g, fill_value=0)

    if accum is None:
        return pd.DataFrame(columns=["taxi_type", "date", "pickup_place"] + HOUR_COLS)

    out = accum.reset_index()
    out[HOUR_COLS] = out[HOUR_COLS].fillna(0).astype("int64")
    return out


def write_partitioned_by_month(df: pd.DataFrame, output_dir: str) -> List[str]:
    """Write output as year/month partitions under output_dir."""
    out_paths: List[str] = []
    if df.empty:
        return out_paths

    dt = pd.to_datetime(df["date"], errors="coerce")
    df = df.copy()
    df["year"] = dt.dt.year.astype("int64")
    df["month"] = dt.dt.month.astype("int64")

    for (y, m), g in df.groupby(["year", "month"], dropna=False):
        y_i = int(y) if pd.notna(y) else -1
        m_i = int(m) if pd.notna(m) else -1

        out_path = Path(output_dir) / f"year={y_i}" / f"month={m_i:02d}" / "data.parquet"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        g2 = g.drop(columns=["year", "month"])
        g2.to_parquet(str(out_path), index=False)
        out_paths.append(str(out_path))

    return out_paths


def write_tex_report(
    path: str,
    *,
    runtime_s: float,
    peak_rss_mb: float,
    totals: Dict[str, int],
) -> None:
    """Write a tiny TeX report with key stats."""
    lines = []
    lines.append("\\documentclass{article}")
    lines.append("\\begin{document}")
    lines.append("\\section*{Taxi Pipeline Report}")
    lines.append(f"Runtime: {runtime_s:.2f} seconds\\\\")
    lines.append(f"Peak RSS (approx): {peak_rss_mb:.1f} MB\\\\")
    lines.append("\\subsection*{Row Counts}")
    lines.append(f"Input trip rows: {totals.get('input_rows', 0)}\\\\")
    lines.append(f"Pivot rows (pre-clean): {totals.get('pivot_rows', 0)}\\\\")
    lines.append(f"Cleaned rows (intermediate): {totals.get('cleaned_rows', 0)}\\\\")
    lines.append(f"Final output rows: {totals.get('final_rows', 0)}\\\\")
    lines.append("\\subsection*{Bad Rows Ignored}")
    lines.append(f"Bad datetime rows: {totals.get('bad_dt_rows', 0)}\\\\")
    lines.append(f"Bad location rows: {totals.get('bad_loc_rows', 0)}\\\\")
    lines.append(f"Month mismatch rows: {totals.get('month_mismatch_rows', 0)}\\\\")
    lines.append(f"Dropped (low-count) rows: {totals.get('dropped_low_count_rows', 0)}\\\\")
    lines.append("\\end{document}")

    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    global _global_min_rides, _global_partition_size, _global_schema_map

    parser = argparse.ArgumentParser(description="Pivot taxi Parquet files into wide hourly-count tables")
    parser.add_argument("--input-dir", required=True, help="Input directory (local or s3://)")
    parser.add_argument("--output-dir", required=True, help="Output directory")
    parser.add_argument("--min-rides", type=int, default=50, help="Discard pivot rows with total rides < this")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--partition-size", type=str, default=None, help="Row-group chunk size, e.g. 64MB")
    parser.add_argument("--skip-partition-optimization", action="store_true")
    parser.add_argument("--keep-intermediate", action="store_true")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of files")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    t_start = time.perf_counter()

    # 1) Discover
    files = discover_parquet_files(args.input_dir)


    if args.limit is not None:
        files = files[: args.limit]
    
    try:
        _global_schema_map = build_schema_map(files)
    except Exception as e:
        logger.error("Schema check failed: %s", e)
        raise
    logger.info("Discovered %d parquet files", len(files))

    # 2) Partition size
    if args.partition_size:
        partition_size = parse_size(args.partition_size)
    elif args.skip_partition_optimization:
        partition_size = parse_size("128MB")
        logger.info("Using default partition size: 128MB")
    else:
        def _read_fn(f: str, _size: int) -> int:
            try:
                fs = get_filesystem(f) if is_s3_path(f) else None
                pf = pq.ParquetFile(fs.open(f.replace("s3://", ""), "rb") if fs else f)
                return int(pf.metadata.num_rows)
            except Exception:
                return 0

        logger.info("Finding optimal partition size (rough)...")
        result = find_optimal_partition_size(
            files=files[:3],
            candidate=["64MB", "128MB", "256MB"],
            read_fn=_read_fn,
            max_memory=64_000,
        )
        partition_size = parse_size(result["partition_size"])
        logger.info("Chosen partition size: %s", result["partition_size"])

    # Set global variables for multiprocessing
    _global_min_rides = args.min_rides
    _global_partition_size = partition_size

    # 3) Group by month
    groups: Dict[Tuple[Optional[int], Optional[int]], List[str]] = {}
    for f in files:
        ym = infer_month_from_path(f)
        key = (ym[0], ym[1]) if ym else (None, None)
        groups.setdefault(key, []).append(f)

    intermediate_root = Path(args.output_dir) / "_intermediate"
    intermediate_files: List[str] = []

    totals: Dict[str, int] = {
        "input_rows": 0,
        "bad_dt_rows": 0,
        "bad_loc_rows": 0,
        "month_mismatch_rows": 0,
        "pivot_rows": 0,
        "dropped_low_count_rows": 0,
        "cleaned_rows": 0,
    }

    def _sort_key(k: Tuple[Optional[int], Optional[int]]):
        y, m = k
        if y is None or m is None:
            return (10**9, 10**9)
        return (y, m)

    for (y, m) in sorted(groups.keys(), key=_sort_key):
        month_files = groups[(y, m)]
        if y is None or m is None:
            out_dir = str(intermediate_root / "year=unknown" / "month=unknown")
            logger.info("Processing %d files with unknown month", len(month_files))
        else:
            out_dir = str(intermediate_root / f"year={int(y)}" / f"month={int(m):02d}")
            logger.info("Processing %d files for %04d-%02d", len(month_files), int(y), int(m))

        task_args = [(f, out_dir) for f in month_files]

        with Pool(args.workers) as pool:
            for res in tqdm(pool.imap_unordered(process_file_task, task_args), total=len(task_args), desc=f"{y}-{m}"):
                if res is None:
                    continue
                totals["input_rows"] += res.input_rows
                totals["bad_dt_rows"] += res.bad_dt_rows
                totals["bad_loc_rows"] += res.bad_loc_rows
                totals["month_mismatch_rows"] += res.month_mismatch_rows
                totals["pivot_rows"] += res.pivot_rows
                totals["dropped_low_count_rows"] += res.dropped_low_count_rows
                totals["cleaned_rows"] += res.cleaned_rows
                if res.intermediate_path:
                    intermediate_files.append(res.intermediate_path)

    # 4) Combine
    logger.info("Combining %d intermediate files...", len(intermediate_files))
    final_df = combine_intermediates_incremental(intermediate_files)
    totals["final_rows"] = int(len(final_df))

    out_files = write_partitioned_by_month(final_df, args.output_dir)
    logger.info("Wrote %d month partitions", len(out_files))

    # 5) Cleanup intermediates
    if not args.keep_intermediate:
        import shutil
        shutil.rmtree(intermediate_root, ignore_errors=True)

    runtime_s = time.perf_counter() - t_start
    peak_self = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_child = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    peak_rss_mb = max(peak_self, peak_child) / 1024.0

    report_path = str(Path(args.output_dir) / "report.tex")
    write_tex_report(report_path, runtime_s=runtime_s, peak_rss_mb=peak_rss_mb, totals=totals)
    logger.info("Wrote report: %s", report_path)


if __name__ == "__main__":
    main()
