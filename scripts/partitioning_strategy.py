import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsPartitioning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims_df = spark.read.parquet("data/processed/claims_cleaned")

print("\n========== INITIAL PARTITION INFORMATION ==========")

print("Available parallelism:", spark.sparkContext.defaultParallelism)
print("Total claims:", claims_df.count())
print("Original partitions:", claims_df.rdd.getNumPartitions())
print("Default shuffle partitions:", spark.conf.get("spark.sql.shuffle.partitions"))


def inspect_partitions(df, title):
    print(f"\n========== {title} ==========")
    print("Partition count:", df.rdd.getNumPartitions())

    (
        df.withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
        .show()
    )


# Original partition distribution.
inspect_partitions(claims_df, "ORIGINAL DISTRIBUTION")

# Increase partitions using repartition.
repartitioned_df = claims_df.repartition(8)

inspect_partitions(repartitioned_df, "REPARTITION TO 8")
repartitioned_df.explain()

# Reduce partitions using coalesce.
coalesced_df = repartitioned_df.coalesce(2)

inspect_partitions(coalesced_df, "COALESCE TO 2")
coalesced_df.explain()

# Validate that partitioning preserves records.
assert claims_df.count() == repartitioned_df.count()
assert claims_df.count() == coalesced_df.count()

print("\nAll partitioning validations passed!")


print("\n========== SHUFFLE PARTITION PERFORMANCE ==========")

original_aqe = spark.conf.get("spark.sql.adaptive.enabled")
original_shuffle = spark.conf.get("spark.sql.shuffle.partitions")

# Disable AQE for a controlled comparison.
spark.conf.set("spark.sql.adaptive.enabled", "false")


def build_aggregation():
    return claims_df.groupBy("claim_type").agg(
        F.count("*").alias("total_claims"),
        F.sum("claim_amount").alias("total_claim_amount"),
    )


# Warm up Spark.
spark.conf.set("spark.sql.shuffle.partitions", "8")
build_aggregation().collect()

benchmark_results = []
expected_result = None

for partition_count in [2, 8, 200, 500]:
    spark.conf.set("spark.sql.shuffle.partitions", str(partition_count))

    start = time.perf_counter()

    aggregated_df = build_aggregation()
    result = aggregated_df.collect()

    elapsed = time.perf_counter() - start

    actual_partitions = aggregated_df.rdd.getNumPartitions()

    print(f"\nConfigured partitions: {partition_count}")
    print(f"Actual partitions: {actual_partitions}")
    print(f"Execution time: {elapsed:.4f} seconds")

    aggregated_df.explain()

    # Validate consistent aggregation results.
    sorted_result = sorted(result, key=lambda row: row.claim_type)

    if expected_result is None:
        expected_result = sorted_result
    else:
        assert sorted_result == expected_result

    benchmark_results.append((partition_count, elapsed))


print("\n========== PERFORMANCE SUMMARY ==========")

for partitions, elapsed in benchmark_results:
    print(f"Partitions: {partitions:3d} | Time: {elapsed:.4f} seconds")

best_partitions, best_time = min(benchmark_results, key=lambda item: item[1])

print(f"\nFastest configuration: {best_partitions} partitions")
print(f"Fastest execution time: {best_time:.4f} seconds")

# Restore original Spark configuration.
spark.conf.set("spark.sql.adaptive.enabled", original_aqe)
spark.conf.set("spark.sql.shuffle.partitions", original_shuffle)

print("\nAll shuffle partition validations passed!")


spark.stop()
