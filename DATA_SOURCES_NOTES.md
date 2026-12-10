# Module 4 — Part B: Data Sources & Formats

## 1. Dataset Generation

Generated synthetic insurance datasets using Faker.

| Dataset | Records |
|---|---:|
| Customers | 1,000 |
| Claims | 2,000 |

Generated formats:
- CSV
- JSON Lines (one JSON object per line)

## 2. Reading Data Sources

Used Spark DataFrameReader to read CSV and JSON datasets.

CSV options:
- `header=true`
- `inferSchema=true`
- `mode=FAILFAST`

JSON option:
- `mode=FAILFAST`

All datasets loaded successfully with the expected record counts.

## 3. Writing Parquet

Converted claims and customers datasets into Parquet format.

Output:
- `data/processed/claims_parquet`
- `data/processed/customers_parquet`

Both datasets retained their expected record counts and schemas.

## 4. File Size Comparison

Measured claims dataset sizes:

| Format | Size |
|---|---:|
| CSV | 94.23 KB |
| JSON | 291.43 KB |
| Parquet | 26.29 KB |

Parquet was approximately 72% smaller than CSV and 91% smaller than JSON.

## 5. CSV vs Parquet Performance

Executed the same aggregation on both formats:

- Grouped claims by `claim_type`.
- Calculated the sum of `claim_amount`.

| Format | Execution time |
|---|---:|
| CSV | 0.3104 seconds |
| Parquet | 0.1884 seconds |

Parquet was approximately 39.3% faster in this run. These are single-run measurements on a local dataset, not a controlled benchmark.

## 6. Column Pruning

Inspected physical execution plans using `explain(mode="formatted")`.

Both CSV and Parquet scans read only:

- `claim_type`
- `claim_amount`

Parquet uses a columnar storage format and supports vectorized reading.

Column pruning reduces unnecessary data reads when queries select only a subset of columns.

## 7. Partitioning Analysis

Measured distinct values:

| Column | Distinct values |
|---|---:|
| claim_type | 3 |
| claim_status | 5 |
| priority | 3 |

Selected `claim_type` as the partition column because it has low cardinality and meaningful business categories.

Created partitioned Parquet output:

`data/processed/claims_partitioned`

Partition folders:
- `claim_type=Health`
- `claim_type=Motor`
- `claim_type=Property`

Record distribution:

| Partition | Claims |
|---|---:|
| Health | 671 |
| Motor | 634 |
| Property | 695 |
| Total | 2,000 |

## 8. Partition Pruning

Filtered the partitioned dataset for Motor claims.

Result: 634 records.

The physical plan showed:

`PartitionFilters: [isnotnull(claim_type), (claim_type = Motor)]`

This confirms Spark can skip irrelevant partition directories when filtering on the partition column.

## 9. Design Decisions

- CSV is useful for simple, human-readable data exchange.
- JSON supports flexible and semi-structured records.
- Parquet is preferred for analytical workloads because of columnar storage, compression, and efficient column reads.
- Low-cardinality business categories are suitable partition candidates.
- High-cardinality identifiers such as `claim_id` should not be used as partition columns for this dataset.

## CSV Malformed Record Handling

| Mode | Behavior | Verified Result |
|---|---|---|
| PERMISSIVE | Retains malformed records and captures corrupt data | 3 records |
| DROPMALFORMED | Removes malformed records | 2 records |
| FAILFAST | Raises an exception when malformed data is encountered | Py4JJavaError |

## Multi-line JSON Reading

- Used `multiLine=true` to read a formatted JSON document spanning multiple lines.
- Successfully parsed one insurance claim with all six fields.
- Verified automatic schema inference.

## Parquet Writing Modes

| Mode | Behavior | Verified Result |
|---|---|---|
| overwrite | Replaces existing data | 2 records |
| append | Adds records to existing data | 4 records |
| error | Raises an exception if the destination exists | AnalysisException |
| ignore | Preserves existing data | Original 2 records |

## Code Quality and Cleanup

- Replaced generic exception handling with specific exceptions.
- Stored generated demonstration files under `data/processed/`.
- Excluded generated processed datasets through `.gitignore`.
- Ruff linting and formatting checks passed.


## Completion

Module 4 Part B — Data Sources & Formats completed.
