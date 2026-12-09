
# Module 4 - Part A: Spark SQL Notes

## 1. Temporary Views

Registered two DataFrames as temporary views:

- claims
- customers

Used createOrReplaceTempView() to make them
available through spark.sql().

These views exist only during the SparkSession.

## 2. DataFrame API vs Spark SQL

Reimplemented the claims aggregation using SQL.

Both implementations calculate:

- Total claims
- Total claim amount
- Average claim amount
- Minimum claim amount
- Maximum claim amount

Used exceptAll() in both directions to verify
that both implementations return identical results.

## 3. Execution Plan Comparison

Both aggregation implementations produced equivalent
physical execution plans.

Common operators:

- Scan CSV: Reads the source dataset.
- HashAggregate: Performs partial and final aggregation.
- Exchange: Redistributes data between partitions.
- Sort: Orders the aggregated results.
- AdaptiveSparkPlan: Allows Spark to optimize execution.

The internal expression IDs and plan IDs differ,
but the physical operator structure is equivalent.

Both SQL and DataFrame API operations are optimized
by Catalyst. They are not separate execution engines.

## 4. SQL JOIN Analysis

Registered claims and customers as temporary views.

Used a SQL LEFT JOIN on customer_id and grouped
the results by city.

The SQL result matched the DataFrame API result.

The SQL physical plan used BroadcastHashJoin
with LeftOuter join type and BuildRight.

Spark broadcast the smaller customer dataset
to support the join.

## 5. Design Decisions

I used the DataFrame API for programmatic
transformations and SQL for analyst-friendly
queries.

Both approaches can be used depending on readability and team requirements.
