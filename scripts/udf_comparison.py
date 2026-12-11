import time
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def classify_risk(amount):
    if amount is None or amount <= 0:
        return "Invalid"
    if amount < 50000:
        return "Low"
    if amount < 200000:
        return "Medium"
    return "High"


def benchmark(df):
    start = time.perf_counter()

    result = df.groupBy("risk_category").count().collect()

    elapsed = time.perf_counter() - start

    return elapsed, {row["risk_category"]: row["count"] for row in result}


def main():
    spark = (
        SparkSession.builder.appName("InsuranceClaimsUDFComparison")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Generate one million claim amounts, including invalid values.
    claims = (
        spark.range(1_000_000)
        .withColumn(
            "claim_amount",
            F.when(F.col("id") % 100 == 0, F.lit(None)).otherwise(
                (F.col("id") % 500001) - 1000
            ),
        )
        .cache()
    )

    total_claims = claims.count()

    # Approach 1: Python UDF.
    risk_udf = F.udf(classify_risk, StringType())

    udf_df = claims.withColumn(
        "risk_category",
        risk_udf(F.col("claim_amount")),
    )

    # Approach 2: Spark built-in functions.
    amount = F.col("claim_amount")

    builtin_df = claims.withColumn(
        "risk_category",
        F.when(amount.isNull() | (amount <= 0), "Invalid")
        .when(amount < 50000, "Low")
        .when(amount < 200000, "Medium")
        .otherwise("High"),
    )

    # Warm up both approaches before measuring.
    benchmark(udf_df)
    benchmark(builtin_df)

    udf_times = []
    builtin_times = []

    # Repeat measurements and alternate execution order.
    for iteration in range(3):
        if iteration % 2 == 0:
            udf_time, udf_result = benchmark(udf_df)
            builtin_time, builtin_result = benchmark(builtin_df)
        else:
            builtin_time, builtin_result = benchmark(builtin_df)
            udf_time, udf_result = benchmark(udf_df)

        udf_times.append(udf_time)
        builtin_times.append(builtin_time)

        assert udf_result == builtin_result
        assert sum(builtin_result.values()) == total_claims

    # Validate that both implementations match row by row.
    mismatches = (
        builtin_df.withColumn(
            "udf_risk_category",
            risk_udf(F.col("claim_amount")),
        )
        .filter(~F.col("risk_category").eqNullSafe(F.col("udf_risk_category")))
        .count()
    )

    assert mismatches == 0, "Risk classification mismatch"

    udf_median = median(udf_times)
    builtin_median = median(builtin_times)

    print("\n========== UDF PERFORMANCE COMPARISON ==========")
    print(f"Total claims: {total_claims}")
    print(f"Risk distribution: {builtin_result}")
    print(f"Python UDF median time: {udf_median:.4f} seconds")
    print(f"Built-in median time: {builtin_median:.4f} seconds")
    print(f"Built-in speedup: {udf_median / builtin_median:.2f}x")
    print(f"Classification mismatches: {mismatches}")

    print("\n========== PYTHON UDF EXECUTION PLAN ==========")
    udf_df.explain()

    print("\n========== BUILT-IN EXECUTION PLAN ==========")
    builtin_df.explain()

    claims.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
