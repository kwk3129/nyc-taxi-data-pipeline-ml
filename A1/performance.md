# Performance Summary Report

## Runtime & Memory
- **Total runtime:** 1399.16 seconds (23.3 minutes)
- **Peak memory usage:** 4539.6 MB (4.43 GB)
- **Instance:** r8i.4xlarge (16 vCPU, 128 GB RAM)
- **Workers:** 6

## Row Counts
- **Total input rows:** 3,070,155,361
- **Total discarded rows:** 175,411,773 (5.71%)
- **Intermediate pivot rows:** 2,871,400
- **Final output rows:** 1,436,667

## Discarded Rows Breakdown
| Reason | Count | Percentage |
|--------|-------|------------|
| Bad datetime | 0 | 0.0000% |
| Bad location | 173,960,042 | 5.67% |
| Month mismatch | 16,998 | 0.0006% |
| < 50 rides | 1,434,733 | 0.0467% |
| **Total** | **175,411,773** | **5.71%** |

## Date Consistency Issues
- **Month mismatch rows:** 16,998
- **Files with date issues:** 137 out of 419 files
- **Percentage of total:** 0.0006%

## Files Skipped
- **Total skipped:** 24 files
- **Years affected:** 2009, 2010
- **Reason:** No PULocationID column (uses Start_Lat/Start_Lon instead)

| File | Reason |
|------|--------|
| yellow_tripdata_2009-01.parquet | No PULocationID column |
| yellow_tripdata_2009-02.parquet | No PULocationID column |
| yellow_tripdata_2009-03.parquet | No PULocationID column |
| yellow_tripdata_2009-04.parquet | No PULocationID column |
| yellow_tripdata_2009-05.parquet | No PULocationID column |
| yellow_tripdata_2009-06.parquet | No PULocationID column |
| yellow_tripdata_2009-07.parquet | No PULocationID column |
| yellow_tripdata_2009-08.parquet | No PULocationID column |
| yellow_tripdata_2009-09.parquet | No PULocationID column |
| yellow_tripdata_2009-10.parquet | No PULocationID column |
| yellow_tripdata_2009-11.parquet | No PULocationID column |
| yellow_tripdata_2009-12.parquet | No PULocationID column |
| yellow_tripdata_2010-01.parquet | No PULocationID column |
| yellow_tripdata_2010-02.parquet | No PULocationID column |
| yellow_tripdata_2010-03.parquet | No PULocationID column |
| yellow_tripdata_2010-04.parquet | No PULocationID column |
| yellow_tripdata_2010-05.parquet | No PULocationID column |
| yellow_tripdata_2010-06.parquet | No PULocationID column |
| yellow_tripdata_2010-07.parquet | No PULocationID column |
| yellow_tripdata_2010-08.parquet | No PULocationID column |
| yellow_tripdata_2010-09.parquet | No PULocationID column |
| yellow_tripdata_2010-10.parquet | No PULocationID column |
| yellow_tripdata_2010-11.parquet | No PULocationID column |
| yellow_tripdata_2010-12.parquet | No PULocationID column |

## Row Breakdown by Year
| Year | Rows | Percentage |
|------|------|------------|
| 2011 | 40,758 | 2.84% |
| 2012 | 39,223 | 2.73% |
| 2013 | 37,713 | 2.63% |
| 2014 | 69,821 | 4.86% |
| 2015 | 136,928 | 9.53% |
| 2016 | 150,127 | 10.45% |
| 2017 | 147,419 | 10.26% |
| 2018 | 152,315 | 10.60% |
| 2019 | 136,522 | 9.50% |
| 2020 | 136,630 | 9.51% |
| 2021 | 134,989 | 9.40% |
| 2022 | 144,718 | 10.07% |
| 2023 | 109,504 | 7.62% |

## Row Breakdown by Taxi Type
| Taxi Type | Rows | Percentage |
|-----------|------|------------|
| fhv | 435,416 | 30.31% |
| fhvhv | 422,805 | 29.43% |
| green | 185,467 | 12.91% |
| yellow | 392,979 | 27.35% |

## Row Breakdown by Year and Taxi Type
| Year | yellow | green | fhv | fhvhv | Total |
|------|--------|-------|-----|-------|-------|
| 2011 | 40,758 | 0 | 0 | 0 | 40,758 |
| 2012 | 39,223 | 0 | 0 | 0 | 39,223 |
| 2013 | 37,713 | 0 | 0 | 0 | 37,713 |
| 2014 | 38,316 | 31,505 | 0 | 0 | 69,821 |
| 2015 | 37,190 | 33,695 | 66,043 | 0 | 136,928 |
| 2016 | 36,394 | 29,323 | 84,410 | 0 | 150,127 |
| 2017 | 34,589 | 23,441 | 89,389 | 0 | 147,419 |
| 2018 | 33,980 | 26,576 | 91,759 | 0 | 152,315 |
| 2019 | 0 | 23,448 | 29,515 | 83,559 | 136,522 |
| 2020 | 23,631 | 6,434 | 16,702 | 89,863 | 136,630 |
| 2021 | 25,853 | 3,901 | 14,736 | 90,499 | 134,989 |
| 2022 | 26,299 | 4,089 | 23,585 | 90,745 | 144,718 |
| 2023 | 19,033 | 3,055 | 19,277 | 68,139 | 109,504 |

## Schema Summary
- **Output columns:** 27
- **Index columns:** taxi_type, date, pickup_place
- **Hour columns:** hour_0, hour_1, hour_2, ..., hour_23 (24 columns)
- **Total columns:** 3 index + 24 hour = 27 columns
