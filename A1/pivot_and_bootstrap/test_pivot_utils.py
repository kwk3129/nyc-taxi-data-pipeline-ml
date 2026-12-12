# pivot_and_bootstrap/test_pivot_utils.py
import pytest
import pandas as pd
import numpy as np
from pivot_utils import (
    find_pickup_datetime_col,
    find_pickup_location_col,
    infer_taxi_type_from_path,
    infer_month_from_path,
    cleanup_low_count_rows,
    pivot_counts_date_taxi_type_location,
    ColumnNotFoundError,
    AmbiguousColumnError
)
from partition_optimization import parse_size

# --- Column Detection ---

def test_find_pickup_datetime_col():
    # Standard TLC column name
    df = pd.DataFrame(columns=["tpep_pickup_datetime", "other_col"])
    assert find_pickup_datetime_col(df) == "tpep_pickup_datetime"
    
    # Mixed case should work
    df = pd.DataFrame(columns=["Pickup_DateTime", "fare"])
    assert find_pickup_datetime_col(df) == "Pickup_DateTime"
    
    # Missing column -> Error
    with pytest.raises(ColumnNotFoundError):
        find_pickup_datetime_col(pd.DataFrame(columns=["fare", "distance"]))

def test_find_pickup_location_col():
    # Common variants
    assert find_pickup_location_col(pd.DataFrame(columns=["PULocationID"])) == "PULocationID"
    assert find_pickup_location_col(pd.DataFrame(columns=["pickup_place"])) == "pickup_place"
    
    # Ambiguous or missing -> Error
    with pytest.raises(ColumnNotFoundError):
         find_pickup_location_col(pd.DataFrame(columns=["dropoff_loc"]))

# --- Path Inference ---

def test_infer_taxi_type():
    assert infer_taxi_type_from_path("s3://bucket/yellow_tripdata_2023.parquet") == "yellow"
    assert infer_taxi_type_from_path("data/green_tripdata.parquet") == "green"
    assert infer_taxi_type_from_path("fhv_tripdata.parquet") == "fhv"
    assert infer_taxi_type_from_path("fhvhv_tripdata.parquet") == "fhvhv"
    assert infer_taxi_type_from_path("unknown_data.parquet") is None

def test_infer_month():
    # Standard filenames
    assert infer_month_from_path("yellow_tripdata_2023-01.parquet") == (2023, 1)
    assert infer_month_from_path("data/2022_12/file.parquet") == (2022, 12)
    # Hive-style partitioning
    assert infer_month_from_path("s3://bucket/data/year=2024/month=05/part0.parquet") == (2024, 5)
    # No date found
    assert infer_month_from_path("random_file.parquet") is None

# --- Pivot Logic ---

def test_pivot_counts():
    data = {
        "taxi_type": ["yellow", "yellow", "yellow"],
        "tpep_pickup_datetime": [
            "2023-01-01 08:00:00", # Hour 8
            "2023-01-01 08:30:00", # Hour 8 (aggregate this)
            "2023-01-01 09:15:00"  # Hour 9
        ],
        "PULocationID": [1, 1, 1]
    }
    df = pd.DataFrame(data)
    
    result = pivot_counts_date_taxi_type_location(df)
    
    # Check index
    assert result.index.names == ["taxi_type", "date", "pickup_place"]
    
    # Check counts
    # Hour 8: should be 2 trips
    count_hour_8 = result.loc[("yellow", pd.to_datetime("2023-01-01").date(), 1), "hour_8"]
    assert count_hour_8 == 2
    
    # Hour 9: should be 1 trip
    count_hour_9 = result.loc[("yellow", pd.to_datetime("2023-01-01").date(), 1), "hour_9"]
    assert count_hour_9 == 1
    
    # Unused hours should be 0
    assert result.loc[("yellow", pd.to_datetime("2023-01-01").date(), 1), "hour_0"] == 0

# --- Cleanup Logic ---

def test_cleanup_low_count_rows():
    # Row 1: Total 60 -> Keep
    # Row 2: Total 40 -> Drop (< 50)
    df = pd.DataFrame({
        "taxi_type": ["yellow", "yellow"],
        "date": ["2023-01-01", "2023-01-02"],
        "pickup_place": [1, 2],
        "hour_0": [30, 20],
        "hour_1": [30, 20]
    })
    
    # Fill remaining hours with 0
    for h in range(2, 24):
        df[f"hour_{h}"] = 0
        
    cleaned_df, stats = cleanup_low_count_rows(df, min_rides=50)
    
    assert len(cleaned_df) == 1
    assert stats.n_input_rows == 2
    assert stats.n_dropped_rows == 1
    
    # Ensure correct row was kept (pickup_place=1)
    assert cleaned_df.iloc[0]["pickup_place"] == 1

# --- Partition Utils ---

def test_parse_size():
    assert parse_size("100MB") == 100 * 1024 * 1024
    assert parse_size("1kb") == 1024
    assert parse_size("2 GB") == 2 * 1024**3
    
    with pytest.raises(ValueError):
        parse_size("invalid")