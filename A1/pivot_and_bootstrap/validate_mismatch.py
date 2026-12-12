# pivot_and_bootstrap/validate_mismatch.py
import pandas as pd
import shutil
import os
from pathlib import Path
from pivot_all_files import process_single_file

def run_validation():
    print("=== Running Month-Mismatch Validation ===")
    
    # Setup directories
    test_dir = Path("test_data_mismatch")
    output_dir = Path("test_output_mismatch")
    
    # Reset environment
    if test_dir.exists(): shutil.rmtree(test_dir)
    if output_dir.exists(): shutil.rmtree(output_dir)
    
    test_dir.mkdir()
    
    # Create dummy file: Filename implies Jan 2023, but data is Feb 2023
    file_path = str(test_dir / "yellow_tripdata_2023-01.parquet")
    
    df_fake = pd.DataFrame({
        "tpep_pickup_datetime": [
            "2023-02-01 10:00:00", 
            "2023-02-02 11:00:00",
            "2023-02-03 12:00:00"
        ],
        "PULocationID": [1, 1, 1],
        # taxi_type is inferred from filename, so not needed here
    })
    df_fake.to_parquet(file_path)
    
    print(f"Created fake file: {file_path} (Filename: Jan, Data: Feb)")
    
    # Process the file
    # Note: Mismatch detection happens before min_rides cleanup
    result = process_single_file(
        file_path=file_path,
        output_dir=str(output_dir),
        min_rides=1  # Keep rows to ensure output file generation
    )
    
    # Check results
    print("\n--- Validation Results ---")
    print(f"Input Rows: {result.input_rows}")
    print(f"Month Mismatch Rows Detected: {result.month_mismatch_rows}")
    
    if result.month_mismatch_rows == 3:
        print("✅ SUCCESS: Correctly identified 3 mismatch rows.")
    else:
        print(f"❌ FAILURE: Expected 3 mismatch rows, found {result.month_mismatch_rows}.")

    # Teardown
    if test_dir.exists(): shutil.rmtree(test_dir)
    if output_dir.exists(): shutil.rmtree(output_dir)

if __name__ == "__main__":
    run_validation()