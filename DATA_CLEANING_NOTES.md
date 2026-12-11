# Module 5 – Part A: Data Cleaning and Transformation

## 1. Objective

Implement data cleaning and transformation techniques using PySpark on the Insurance Claims Analytics project.

## 2. Messy Dataset Generation

Generated intentionally inconsistent datasets to simulate real-world data quality issues:

- Claims: 2,050 records.
- Customers: 1,050 records.
- Missing values, negative claim amounts, inconsistent text formatting, exact duplicates and business-key duplicates.

## 3. Null Handling

| Column | Strategy | Business Reason |
|---|---|---|
| claim_id | Drop | Mandatory claim identifier |
| customer_id | Drop | Mandatory customer identifier |
| claim_amount | Preserve and flag | Avoid introducing incorrect financial values |
| claim_status | Fill with Unknown | Preserve records without assuming a status |
| priority | Fill with Unknown | Avoid assigning an incorrect priority |
| customer_name | Fill with Unknown | Preserve customer information |
| city | Fill with Unknown | Avoid assuming customer location |

Practised subset-based null removal, threshold-based removal, null replacement and missing-value flags.

## 4. Deduplication

- Used `dropDuplicates()` to remove exact duplicate records.
- Used `dropDuplicates(["customer_id"])` to demonstrate business-key deduplication.
- Implemented deterministic customer deduplication using a completeness score and aggregation.
- Quarantined conflicting claim records instead of arbitrarily selecting one claim status.
- Validated record reconciliation and business-key uniqueness.

## 5. Data Transformations

Practised the following built-in PySpark functions:

- `when()` and `otherwise()` for conditional transformations.
- `trim()`, `upper()`, `lower()` and `initcap()` for string standardization.
- `regexp_replace()` for text cleaning.
- `to_date()` for date conversion.
- `date_format()` for deriving formatted date attributes.
- `isNull()` for missing-value identification.

Created a financial eligibility flag to identify claims with valid positive amounts without deleting incomplete financial records.

Financial eligibility represents amount validity, not claim approval.

## 6. Python UDF vs Built-in Functions

Implemented identical claim risk classification logic using a Python UDF and built-in PySpark conditional expressions.

Benchmark dataset: 1,000,000 records.

| Metric | Result |
|---|---:|
| Python UDF median execution time | 0.8711 seconds |
| Built-in median execution time | 0.2306 seconds |
| Performance improvement | 3.78x |
| Execution time reduction | 73.53% |
| Result mismatches | 0 |

Used cached input, warm-up executions and repeated measurements for comparison.

Python UDF execution introduces serialization and communication overhead between the JVM and Python workers. Catalyst cannot optimize the internal Python function logic.

Built-in expressions are visible to Catalyst and allow Spark to optimize execution.

Execution plan observations:

- Python UDF: BatchEvalPython.
- Built-in expression: CASE WHEN.

Built-in functions are preferred whenever equivalent functionality is available. The Python UDF was implemented for learning and performance comparison only.

## 7. Final Data Reconciliation

### Claims

| Operation | Records |
|---|---:|
| Original messy claims | 2,050 |
| Exact duplicates removed | 30 |
| Missing mandatory identifiers removed | 25 |
| Conflicting claim rows quarantined | 40 |
| Final cleaned claims | 1,955 |

Financial eligibility:

- Eligible claims: 1,920.
- Ineligible claims: 35.

### Customers

| Operation | Records |
|---|---:|
| Original messy customers | 1,050 |
| Exact duplicates removed | 20 |
| Missing mandatory identifiers removed | 0 |
| Business-key duplicates removed | 30 |
| Final cleaned customers | 1,000 |

## 8. Known Data Quality Limitation

Identified 39 claims referencing 10 customer IDs that do not exist in the customer dataset.

These records are retained because referential integrity remediation is outside the current cleaning scope. Customer-linked analytics must account for unmatched customer references.

## 9. Parquet Persistence

Successfully saved and verified the following datasets:

| Dataset | Records |
|---|---:|
| data/processed/claims_cleaned | 1,955 |
| data/processed/customers_cleaned | 1,000 |
| data/processed/claims_quarantined | 40 |

Verified record counts and schema compatibility after reading the saved Parquet datasets.

## 10. Implementation Files

- `scripts/generate_messy_dataset.py`
- `scripts/data_quality_inspection.py`
- `scripts/data_cleaning.py`
- `scripts/data_transformations.py`
- `scripts/udf_comparison.py`

## 11. Final Validation

- Cleaning pipeline executed successfully.
- All cleaning assertions passed.
- Parquet persistence verified.
- Ruff lint checks passed.
- Ruff formatting checks passed.

## Conclusion

Successfully completed Module 5 Part A by implementing practical data cleaning, null handling, deduplication, conditional transformations, string and date transformations, and Python UDF performance comparison.

The cleaned Parquet datasets will be reused in Part B for window function operations.