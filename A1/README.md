# NYC Taxi Data Processing Pipeline (DSC291 Group 9)

This pipeline processes NYC TLC taxi trip Parquet data by pivoting trip-level records into hourly counts, aggregating them into a single wide table, and identifying data consistency issues (e.g., month-mismatches).

## Features

- **Pivoting**: Converts trip-level records into hourly counts grouped by date, taxi type, and pickup location
- **Data Validation**: Detects and reports rows with invalid datetimes, missing locations, and month mismatches
- **S3 Support**: Works with both local files and S3 paths (supports public S3 buckets)
- **Parallel Processing**: Multi-process file processing for improved performance
- **Partition Optimization**: Automatically finds optimal partition sizes for memory-efficient processing
- **Data Quality Filtering**: Removes rows with low ride counts (configurable threshold)
- **Hive-style Partitioning**: Outputs data organized by year/month partitions

## Setup

Create an isolated Python environment and install dependencies.

```bash
# 1. Create and activate virtual environment
python3 -m venv .venv
# Mac/Linux:
source .venv/bin/activate
# Windows:
# .venv\Scripts\activate

# 2. Upgrade pip
pip install -U pip

# 3. Install runtime dependencies
pip install -r requirements.txt

# 4. Install testing dependencies
pip install -r requirements-dev.txt
```

### Dependencies

**Runtime dependencies** (`requirements.txt`):
- `pandas>=2.0,<3.0` - Data manipulation and analysis
- `pyarrow>=14.0.0` - Parquet file I/O
- `tqdm>=4.66.0` - Progress bars
- `s3fs>=2023.10.0` - S3 filesystem support

**Development dependencies** (`requirements-dev.txt`):
- `pytest>=7.0,<9.0` - Testing framework

## Usage

### 1. Run the Main Pipeline

To process all Parquet files, aggregate them into a single wide table, and upload to S3:

```bash
python3 pivot_and_bootstrap/pivot_all_files.py \
  --input-dir "s3://dsc291-ucsd/taxi/Dataset/" \
  --output-dir "output" \
  --min-rides 50 \
  --workers 4 \
  --partition-size "128MB"
```

#### CLI Arguments

- `--input-dir` (required): Source directory containing Parquet files (local path or `s3://...`)
- `--output-dir` (required): Destination for intermediate files and the final Parquet table
- `--min-rides` (default: 50): Discard rows with fewer than this many total rides across all hours
- `--workers` (default: 4): Number of parallel processes to use for file processing
- `--partition-size` (optional): Row-group chunk size for reading large files (e.g., `"64MB"`, `"128MB"`, `"256MB"`). If not specified, the pipeline will automatically find the optimal size
- `--skip-partition-optimization` (flag): Skip automatic partition size optimization and use default 128MB
- `--keep-intermediate` (flag): Keep intermediate files after processing (default: deleted)
- `--limit` (optional): Limit the number of files to process (useful for testing)

#### Output Structure

The pipeline generates:

1. **Intermediate files**: Pivoted data for each input file (stored in `_intermediate/` subdirectory, deleted by default)
2. **Final partitioned output**: Hive-style partitioned Parquet files organized by year/month:
   ```
   output_dir/
   ├── year=2023/
   │   ├── month=01/
   │   │   └── data.parquet
   │   ├── month=02/
   │   │   └── data.parquet
   │   └── ...
   └── report.tex
   ```
3. **Report file**: A LaTeX report (`report.tex`) containing processing statistics:
   - Runtime and peak memory usage
   - Row counts (input, pivot, cleaned, final)
   - Bad rows statistics (invalid datetime, missing location, month mismatches, low-count drops)

#### Output Schema

The final Parquet table contains the following columns:
- `taxi_type`: Type of taxi (yellow, green, fhv, fhvhv, or unknown)
- `date`: Date of the trips
- `pickup_place`: Pickup location ID
- `hour_0` through `hour_23`: Count of rides for each hour (0-23)
- `year`: Year (inferred from date or file path)
- `month`: Month (inferred from date or file path)

### 2. Running Tests

We include a comprehensive test suite to verify column detection, pivoting logic, and data validation.

#### A. Unit Tests

Runs standard tests for utility functions (column inference, cleanup logic, pivot operations, etc.):

```bash
cd pivot_and_bootstrap
python -m pytest test_pivot_utils.py -v
```

The test suite covers:
- Column detection (pickup datetime and location columns)
- Path inference (taxi type and month/year from filenames)
- Pivot logic (trip-level to hourly counts aggregation)
- Cleanup logic (removing low-count rows)
- Partition size parsing utilities

#### B. Month-Mismatch Validation

Runs a specific validation script to ensure the pipeline correctly detects and reports rows where the data timestamp does not match the file's expected month (e.g., February data inside a January file):

```bash
# Make sure you are in the pivot_and_bootstrap directory
cd pivot_and_bootstrap
python validate_mismatch.py
```

This validation script:
- Creates a test file with a filename indicating one month (e.g., `2023-01`)
- Populates it with data from a different month (e.g., `2023-02`)
- Verifies that the pipeline correctly identifies and counts the mismatch rows

## S3 Output Location

We upload output manually to S3

The final single wide table (Parquet) for the full dataset is stored at:

```
s3://dsc291-group9-taxi-output/output/
```

The output is organized in Hive-style partitions by year and month. Each partition contains a `data.parquet` file with the aggregated hourly counts for that time period.

## Project Structure

```
DSC291_Group9/
├── pivot_and_bootstrap/
│   ├── __init__.py
│   ├── pivot_all_files.py      # Main pipeline script
│   ├── pivot_utils.py           # Core utilities (column detection, pivoting, cleanup)
│   ├── s3_utils.py              # S3 and file discovery utilities
│   ├── partition_optimization.py # Partition size optimization
│   ├── test_pivot_utils.py      # Unit tests
│   └── validate_mismatch.py     # Month-mismatch validation script
├── requirements.txt             # Runtime dependencies
├── requirements-dev.txt         # Development dependencies
└── README.md                    # This file
```

## Data Processing Details

### Processing Steps

1. **File Discovery**: Recursively discovers all Parquet files in the input directory (supports local and S3)
2. **File Grouping**: Groups files by year/month for batch processing
3. **Parallel Processing**: Processes files in parallel using multiprocessing:
   - Reads Parquet files in optimized chunks (row groups)
   - Detects pickup datetime and location columns automatically
   - Validates data (checks for invalid datetimes, missing locations, month mismatches)
   - Pivots trip-level data into hourly counts grouped by (date, pickup_place)
   - Filters out rows with total rides below the threshold
4. **Aggregation**: Combines intermediate files into a single wide table
5. **Partitioning**: Writes final output in Hive-style partitions (year/month)
6. **Cleanup**: Removes intermediate files (unless `--keep-intermediate` is specified)
7. **Reporting**: Generates a LaTeX report with processing statistics

### Data Quality Checks

The pipeline performs several data quality checks:

- **Invalid Datetime**: Rows where the pickup datetime cannot be parsed are excluded
- **Missing Location**: Rows with missing pickup location IDs are excluded
- **Month Mismatch**: Rows where the data timestamp doesn't match the file's expected month are detected and counted (but excluded from output)
- **Low Count Filtering**: Rows with total rides across all hours below the threshold are removed

## Troubleshooting

### ModuleNotFoundError

**Problem**: `ModuleNotFoundError: No module named 'pivot_utils'` or similar

**Solution**: 
- Ensure you have activated the virtual environment: `source .venv/bin/activate` (Mac/Linux) or `.venv\Scripts\activate` (Windows)
- Verify dependencies are installed: `pip install -r requirements.txt`
- Make sure you're running commands from the project root directory, or use the full module path

### Memory Errors

**Problem**: `MemoryError` or system runs out of memory

**Solution**: 
- Try reducing `--workers` (e.g., `--workers 2`)
- Adjust `--partition-size` to a smaller value (e.g., `"64MB"` instead of `"128MB"`)
- Use `--skip-partition-optimization` to use the default partition size
- Process files in batches using `--limit` to test with fewer files first

### S3 Access Errors

**Problem**: `AccessDenied` or connection errors when accessing S3

**Solution**:
- Verify the S3 bucket is publicly accessible (for anonymous access)
- Check that the S3 path format is correct: `s3://bucket-name/path/`
- Ensure `s3fs` is properly installed: `pip install s3fs>=2023.10.0`
- For private buckets, you may need to configure AWS credentials (not currently supported in this version)

### Column Detection Errors

**Problem**: `ColumnNotFoundError` or `AmbiguousColumnError`

**Solution**:
- Verify your Parquet files contain pickup datetime and location columns
- Check that column names match common TLC taxi data formats:
  - Datetime: `tpep_pickup_datetime`, `lpep_pickup_datetime`, `pickup_datetime`
  - Location: `PULocationID`, `pu_location_id`, `pickup_location_id`
- The detection is case-insensitive, but ambiguous matches will raise an error

### Slow Processing

**Problem**: Pipeline runs very slowly

**Solution**:
- Increase `--workers` if you have available CPU cores and memory
- Let the pipeline auto-optimize partition size (don't use `--skip-partition-optimization`)
- For S3, ensure you have good network bandwidth
- Consider processing files in smaller batches if dealing with very large datasets

## License

This project is part of DSC291 coursework.
