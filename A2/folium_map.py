"""
folium_map.py

Reads:
  1) HW1 wide parquet table from S3 (partitioned year=*/month=*/data.parquet)
  2) pca_model.pkl (produced by Part 1) containing eigenvectors (loadings)
  3) taxi_zones.geojson reprojected from taxi_zones.shp

Computes:
  - PC1/PC2 scores per row using:
      - column-mean imputation for NaNs (excluding missing)
      - centering by feature means (computed after imputation)
      - projection onto first 2 eigenvectors
  - Aggregates scores to pickup_place (weighted by total rides in that row)
  - Visualizes:
      - PC1 as choropleth over taxi zone polygons
      - PC2 as centroid circle marker layer (size/opacity ~ |PC2|)

Outputs:
  - pc1_pc2_folium_map.html (local)

Usage example:
  python folium_map.py \
    --wide_parquet "s3://dsc291-group9-taxi-output/output/year=*/month=*/data.parquet" \
    --pca_model "pca_model.pkl" \
    --geojson_s3 "data/taxi_zones.geojson" \
    --out_html "pc1_pc2_folium_map.html" \
    --out_s3 "s3://dsc291-group9-taxi-output/output/pc1_pc2_folium_map.html"
"""

from __future__ import annotations

import argparse
import json
import math
import os
import pickle
from typing import Any, Dict, Tuple, Optional

import numpy as np
import pandas as pd

import dask.dataframe as dd
import dask.array as da

import folium
import s3fs


def hour_cols_24() -> list[str]:
    return [f"hour_{h}" for h in range(24)]


def load_geojson_from_s3(geojson_s3: str) -> Dict[str, Any]:
    fs = s3fs.S3FileSystem(anon=False)
    path = geojson_s3.replace("s3://", "")
    with fs.open(path, "r") as f:
        return json.load(f)


def save_html_to_s3(local_html: str, out_s3: str) -> None:
    fs = s3fs.S3FileSystem(anon=False)
    dest = out_s3.replace("s3://", "")
    fs.put(local_html, dest)


def extract_eigenvectors(model_obj: Any) -> np.ndarray:
    """
    Supports:
      - dict with key 'eigenvectors'
      - raw numpy array directly pickled
    """
    if isinstance(model_obj, dict) and "eigenvectors" in model_obj:
        V = np.asarray(model_obj["eigenvectors"])
    else:
        V = np.asarray(model_obj)
    if V.shape[0] != 24:
        raise ValueError(f"Expected eigenvectors with 24 rows (hours). Got shape={V.shape}")
    return V


def compute_impute_and_feature_means(df: dd.DataFrame, hours: list[str]) -> Tuple[np.ndarray, np.ndarray]:
    """
    HW2 Part 1 rule:
      - Replace missing values with average of column (excluding missing values)
    For scores we also need centering mean, computed after imputation.
    """
    X = df[hours].to_dask_array(lengths=True).astype(np.float64)
    impute_means = da.nanmean(X, axis=0)                # exclude NaNs
    X_imp = da.where(da.isnan(X), impute_means, X)
    feature_means = da.mean(X_imp, axis=0)

    return np.array(impute_means.compute()), np.array(feature_means.compute())


def add_pc_scores(
    df: dd.DataFrame,
    hours: list[str],
    V2: np.ndarray,
    impute_means: np.ndarray,
    feature_means: np.ndarray,
) -> dd.DataFrame:
    """
    Adds pc1, pc2 columns to a Dask dataframe using map_partitions for speed.
    """
    def _score_partition(pdf: pd.DataFrame) -> pd.DataFrame:
        Xp = pdf[hours].to_numpy(dtype=np.float64, copy=True)

        # impute NaNs with column means
        nan_mask = np.isnan(Xp)
        if nan_mask.any():
            # column indices where NaN
            cols = np.where(nan_mask)[1]
            Xp[nan_mask] = impute_means[cols]

        # center
        Xp -= feature_means

        Z = Xp @ V2  # (n, 2)
        out = pdf.copy()
        out["pc1"] = Z[:, 0]
        out["pc2"] = Z[:, 1]
        return out

    meta = df._meta.assign(pc1=np.float64(), pc2=np.float64())
    return df.map_partitions(_score_partition, meta=meta)


def weighted_aggregate_by_zone(
    df_scores: dd.DataFrame,
    hours: list[str],
    zone_col: str = "pickup_place",
) -> pd.DataFrame:
    """
    Weighted mean pc1/pc2 per pickup_place using weight = total rides across 24 hours.
    Uses only groupby(sum) (fast & stable in Dask).
    """
    # total rides per row
    total_rides = df_scores[hours].sum(axis=1)
    df_scores = df_scores.assign(total_rides=total_rides)

    df_scores = df_scores.assign(
        w_pc1=df_scores["pc1"] * df_scores["total_rides"],
        w_pc2=df_scores["pc2"] * df_scores["total_rides"],
    )

    g = df_scores.groupby(zone_col).agg(
        sum_w=("total_rides", "sum"),
        sum_w_pc1=("w_pc1", "sum"),
        sum_w_pc2=("w_pc2", "sum"),
        n_rows=("pc1", "count"),
    )
    out = g.compute().reset_index()

    # weighted means (fallback to simple mean if sum_w == 0)
    out["pc1"] = out["sum_w_pc1"] / out["sum_w"].replace({0: np.nan})
    out["pc2"] = out["sum_w_pc2"] / out["sum_w"].replace({0: np.nan})

    # If any sum_w==0 (rare), compute unweighted mean for those zones
    need_fallback = out["pc1"].isna() | out["pc2"].isna()
    if need_fallback.any():
        # compute simple mean for those zones only
        zones = out.loc[need_fallback, zone_col].tolist()
        simple = (
            df_scores[df_scores[zone_col].isin(zones)]
            .groupby(zone_col)[["pc1", "pc2"]]
            .mean()
            .compute()
            .reset_index()
        )
        out = out.merge(simple, on=zone_col, how="left", suffixes=("", "_simple"))
        out.loc[need_fallback, "pc1"] = out.loc[need_fallback, "pc1_simple"]
        out.loc[need_fallback, "pc2"] = out.loc[need_fallback, "pc2_simple"]
        out = out.drop(columns=["pc1_simple", "pc2_simple"])

    out["total_rides"] = out["sum_w"]
    out = out.drop(columns=["sum_w", "sum_w_pc1", "sum_w_pc2"])
    return out


def centroid_of_geometry(geom: Dict[str, Any]) -> Optional[Tuple[float, float]]:
    """
    Approximate centroid for Polygon/MultiPolygon without shapely.
    Returns (lat, lon) in EPSG:4326 assuming the geojson is in lon/lat.
    """
    gtype = geom.get("type")
    coords = geom.get("coordinates")
    if not coords:
        return None

    points = []

    if gtype == "Polygon":
        outer = coords[0]
        points.extend(outer)

    elif gtype == "MultiPolygon":
        for poly in coords:
            if poly and poly[0]:
                points.extend(poly[0])
    else:
        return None

    if not points:
        return None

    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    lon = float(np.mean(xs))
    lat = float(np.mean(ys))
    return lat, lon


def build_folium_map(
    geo: Dict[str, Any],
    zone_stats: pd.DataFrame,
    geo_id_field: str,
    zone_col: str,
    out_html: str,
) -> None:
    zone_stats = zone_stats.copy()
    zone_stats[zone_col] = pd.to_numeric(zone_stats[zone_col], errors="coerce").astype("Int64")

    # Build lookup for pc2 layer
    pc2_lookup = zone_stats.set_index(zone_col)["pc2"].to_dict()
    pc1_min = float(np.nanmin(zone_stats["pc1"].to_numpy()))
    pc1_max = float(np.nanmax(zone_stats["pc1"].to_numpy()))
    pc2_abs = np.abs(zone_stats["pc2"].to_numpy())
    pc2_min = float(np.nanmin(pc2_abs))
    pc2_max = float(np.nanmax(pc2_abs))

    def pc2_to_radius(v: float) -> float:
        if v is None or (isinstance(v, float) and math.isnan(v)) or pc2_max == pc2_min:
            return 3.0
        t = (abs(v) - pc2_min) / (pc2_max - pc2_min)
        return 3.0 + 10.0 * float(np.clip(t, 0, 1))

    def pc2_to_opacity(v: float) -> float:
        if v is None or (isinstance(v, float) and math.isnan(v)) or pc2_max == pc2_min:
            return 0.3
        t = (abs(v) - pc2_min) / (pc2_max - pc2_min)
        return 0.25 + 0.65 * float(np.clip(t, 0, 1))

    # Base map centered on NYC
    m = folium.Map(location=[40.75, -73.97], zoom_start=11, tiles="CartoDB positron")

    # PC1 choropleth (polygons)
    choropleth = folium.Choropleth(
        geo_data=geo,
        data=zone_stats[[zone_col, "pc1"]],
        columns=[zone_col, "pc1"],
        key_on=f"feature.properties.{geo_id_field}",
        fill_color="YlOrRd",
        fill_opacity=0.75,
        line_opacity=0.2,
        nan_fill_color="#999999",
        legend_name="PC1 (aggregated by pickup_place)",
        name="PC1 choropleth",
    )
    choropleth.add_to(m)

    tooltip_fields = [geo_id_field]
    sample_props = geo.get("features", [{}])[0].get("properties", {})
    if "zone" in sample_props:
        tooltip_fields.append("zone")
    if "borough" in sample_props:
        tooltip_fields.append("borough")

    folium.GeoJson(
        geo,
        name="Zone hover",
        tooltip=folium.GeoJsonTooltip(fields=tooltip_fields),
        style_function=lambda _: {"fillOpacity": 0, "color": "transparent"},
    ).add_to(m)

    # PC2 layer: centroid markers
    pc2_layer = folium.FeatureGroup(name="PC2 centroids (size=|PC2|)", show=True)

    for feat in geo.get("features", []):
        props = feat.get("properties", {})
        zid = props.get(geo_id_field)
        if zid is None:
            continue
        try:
            zid_int = int(zid)
        except Exception:
            continue

        center = centroid_of_geometry(feat.get("geometry", {}))
        if center is None:
            continue

        v2 = pc2_lookup.get(zid_int)
        if v2 is None or (isinstance(v2, float) and math.isnan(v2)):
            continue

        lat, lon = center
        folium.CircleMarker(
            location=[lat, lon],
            radius=pc2_to_radius(float(v2)),
            color="#111111",
            fill=True,
            fill_opacity=pc2_to_opacity(float(v2)),
            popup=folium.Popup(f"{geo_id_field}={zid_int}<br>pc2={float(v2):.4f}", max_width=250),
        ).add_to(pc2_layer)

    pc2_layer.add_to(m)

    folium.LayerControl(collapsed=False).add_to(m)
    m.save(out_html)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--wide_parquet", required=True,
                    help="S3 or local path/glob to wide parquet (e.g. s3://.../output/year=*/month=*/data.parquet)")
    ap.add_argument("--pca_model", required=True, help="Local path to pca_model.pkl from Part 1")
    ap.add_argument("--geojson_s3", required=True, help="Local path to taxi_zones.geojson")
    ap.add_argument("--geo_id_field", default="LocationID",
                    help="GeoJSON feature.properties field that matches pickup_place (default: LocationID)")
    ap.add_argument("--zone_col", default="pickup_place", help="Column in wide parquet identifying zone (default: pickup_place)")
    ap.add_argument("--out_html", default="pc1_pc2_folium_map.html", help="Local output HTML filename")
    ap.add_argument("--out_s3", default="", help="Optional: S3 path to upload HTML output")
    ap.add_argument("--sample_frac", type=float, default=0.0,
                    help="Optional: sample fraction for faster dev runs (e.g. 0.02). 0 means full.")
    args = ap.parse_args()

    hours = hour_cols_24()

    storage_options = {"anon": False}
    df = dd.read_parquet(args.wide_parquet, storage_options=storage_options)

    if args.sample_frac and args.sample_frac > 0:
        df = df.sample(frac=float(args.sample_frac), random_state=42)

    # Load PCA model (eigenvectors)
    with open(args.pca_model, "rb") as f:
        model_obj = pickle.load(f)
    V = extract_eigenvectors(model_obj)
    V2 = V[:, :2]

    # Compute imputation means + centering means from the same dataset (keeps Part 3 consistent even if Part 1 didn't store them)
    impute_means, feature_means = compute_impute_and_feature_means(df, hours)

    # Compute scores
    df_scores = add_pc_scores(df, hours, V2, impute_means, feature_means)

    # Aggregate to zone
    zone_stats = weighted_aggregate_by_zone(df_scores, hours, zone_col=args.zone_col)

    # Load geojson from S3
    geo = load_geojson_from_s3(args.geojson_s3)

    # Build & save map
    build_folium_map(
        geo=geo,
        zone_stats=zone_stats,
        geo_id_field=args.geo_id_field,
        zone_col=args.zone_col,
        out_html=args.out_html,
    )

    print(f"[OK] Wrote {args.out_html}")
    print(f"[INFO] Zones with stats: {zone_stats[args.zone_col].nunique()}")

    # Optional upload
    if args.out_s3.strip():
        save_html_to_s3(args.out_html, args.out_s3.strip())
        print(f"[OK] Uploaded to {args.out_s3.strip()}")


if __name__ == "__main__":
    main()