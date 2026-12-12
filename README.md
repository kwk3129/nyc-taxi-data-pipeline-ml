# NYC Taxi Data Processing & Machine Learning (UCSD DSC 291)

Course project for UCSD DSC 291 (January to March 2026), working with NYC TLC taxi trip records stored in Amazon S3. The project builds a distributed ETL pipeline on a 6-worker AWS EC2 cluster that ingests and processes 3.07 billion trip records, then uses the processed data for exploratory analysis, PCA and geospatial visualization, and machine learning models for taxi-fare prediction and taxi-type classification.

Each subfolder holds one assignment of the project.

## A1: Distributed ETL and hourly pivot
Parallel Python pipeline (multiprocessing, Pandas, PyArrow) that reads NYC TLC Parquet files from local disk or S3, validates rows (invalid datetimes, missing pickup locations, month mismatches), pivots trip-level records into 24-hour ride counts by date, taxi type, and pickup location, and writes the result as Hive-style Parquet partitioned by year and month, with a processing report. The performance summary records a run with 6 workers that processed 3,070,155,361 input rows in about 23 minutes.

## A2: PCA, tail analysis, geospatial map, and bootstrap stability
PCA on the pivoted hourly demand tables, analysis of tail behavior, a Folium map of principal components across NYC taxi zones, and a bootstrap check of eigenvector stability.

## A3: Taxi fare prediction with a GAM
Notebook that predicts NYC taxi fare from non-fare trip features with a Generalized Additive Model (pyGAM), evaluates it with RMSE, MAE, and R², interprets partial dependence plots, and adds a bootstrap analysis as extra credit.

## A4: Data loading and taxi-type classification
Part A loads trip data with Dask and interprets an XGBoost model for yellow taxi trips using a confusion matrix and feature importance. Part B loads the pivoted table, converts hourly counts to proportions, applies PCA, and trains an XGBoost classifier to predict taxi type (yellow or green).
