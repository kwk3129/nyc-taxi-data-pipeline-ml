# DSC291_Group9_A2

## Setup
```bash
pip install -r requirements.txt
```

## Part 1: PCA on Unnormalized Pivot Tables
```bash
python PCA.py
```
Outputs: `pca_model.pkl`, `variance_explained.png`

## Part 2: Tail Behavior Analysis
```bash
python tail_analysis.py
```
Outputs: `coefficient_distribution.png`, `tail_analysis_report.json`

## Part 3: Folium Map
```bash
python folium_map.py \
  --wide_parquet "s3://dsc291-group9-taxi-output/output/" \
  --pca_model pca_model.pkl \
  --geojson_s3 data/taxi_zones.geojson
```
Outputs: `pc1_pc2_folium_map.html`

## Part 4: Bootstrap Stability
```bash
python part4_bootstrap.py \
  --parquet "s3://dsc291-group9-taxi-output/output/" \
  --pkl pca_model.pkl \
  --out_json bootstrap_stability_report.json \
  --out_png eigenvector_stability.png
```
Outputs: `bootstrap_stability_report.json`, `eigenvector_stability.png`

## Data
- Input: HW1 Parquet output from `s3://dsc291-group9-taxi-output/output/`
- GeoJSON: `data/taxi_zones.geojson`
