# Module 5 – Part B: Window Functions

## 1. Objective

Implement PySpark window functions for insurance claims analytics while preserving individual claim records.

Reused the cleaned Parquet dataset generated in Part A, containing 1,955 claims, of which 1,920 are financially eligible.

## 2. Window Specification

- `Window.partitionBy()` groups records by claim type.
- `orderBy()` defines ordering within each partition.
- `over()` applies a window function to the specified partition.
- Used claim ID as a deterministic tie-breaker where required.

## 3. Ranking Functions

Implemented three ranking functions based on descending claim amounts:

- `row_number()`: Assigns unique sequential numbers.
- `rank()`: Assigns equal ranks for tied values and skips subsequent ranks.
- `dense_rank()`: Assigns equal ranks without skipping subsequent ranks.

### Tied Ranking Verification

Actual results from the Motor claims partition:

| Claim ID | Claim Amount | Row Number | Rank | Dense Rank |
|---|---:|---:|---:|---:|
| CLM00774 | 240789 | 318 | 317 | 317 |
| CLM00064 | 237328 | 319 | 319 | 318 |
| CLM01365 | 236662 | 320 | 320 | 319 |

The results demonstrate shared ranks, skipped ranks and continuous dense ranks.

## 4. Top N Claims per Group

Used `row_number()` to retrieve exactly five highest-value claims per claim type.

| Claim Type | Records |
|---|---:|
| Health | 5 |
| Motor | 5 |
| Property | 5 |
| Total | 15 |

Validated that each claim type contains exactly five records.

Selected `row_number()` because `rank()` and `dense_rank()` may return more than five records when ties exist.

## 5. Window Aggregations

Implemented `sum()`, `avg()` and `max()` across claim-type partitions.

Verified Health claim metrics:

| Metric | Value |
|---|---:|
| Total claim amount | 154,971,943 |
| Average claim amount | 242,143.66 |
| Maximum claim amount | 498,662 |

Aggregated values are available alongside individual claim records.

## 6. Running Totals

Calculated cumulative claim amounts ordered by claim date and claim ID.

Used the explicit window frame:

`rowsBetween(Window.unboundedPreceding, Window.currentRow)`

### Manual Verification

| Claim ID | Claim Amount | Running Total |
|---|---:|---:|
| CLM00092 | 269979 | 269979 |
| CLM00268 | 333623 | 603602 |
| CLM00155 | 20217 | 623819 |
| CLM00216 | 351254 | 975073 |
| CLM00313 | 22152 | 997225 |

Manually verified cumulative calculations for the Health partition.

Running totals reset for each claim type.

## 7. Moving Average and Window Frames

Implemented two moving averages:

- `rowsBetween(-2, 0)`: Current claim and previous two claim records.
- `rangeBetween(-2, 0)`: Claims within the current date and previous two calendar days.

Converted claim dates into numeric day values for the bounded range-based window.

Verified results for claim CLM00313:

| Window Frame | Records | Average |
|---|---:|---:|
| Row-based | 3 | 131207.67 |
| Range-based | 5 | 199445.00 |

Row-based windows depend on record positions, while range-based windows depend on ordering values.

## 8. Lag Function

Used `lag()` to retrieve the previous claim amount within each claim type.

Calculated the difference between current and previous claim amounts.

| Claim ID | Current Amount | Previous Amount | Difference |
|---|---:|---:|---:|
| CLM00092 | 269979 | NULL | NULL |
| CLM00268 | 333623 | 269979 | 63644 |
| CLM00155 | 20217 | 333623 | -313406 |

The first record of each partition returns NULL because no previous record exists.

## 9. Window Functions vs GroupBy

| Feature | GroupBy | Window Functions |
|---|---|---|
| Input records | 1920 | 1920 |
| Output records | 3 | 1920 |
| Preserves individual records | No | Yes |
| Supports row-level ranking | No | Yes |

GroupBy alone cannot retrieve ranked individual records because it collapses records into aggregated groups. Window functions preserve individual records and support ranking within partitions.

## 10. Implementation

Script: `scripts/window_functions.py`

Input: `data/processed/claims_cleaned`

Used financially eligible claims for amount-based calculations. No additional datasets or dependencies were introduced.

The known unmatched customer references from Part A do not affect these calculations because no customer join is performed.

## Conclusion

Successfully implemented and verified all required window function concepts, including ranking, top N per group, window aggregations, running totals, moving averages, window frames and lag operations.