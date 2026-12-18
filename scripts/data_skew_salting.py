import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_PATH = "data/processed/claims_skewed"
SHUFFLE_PARTITIONS = 8
SALT_BUCKETS = 8

spark = (
    SparkSession.builder.appName("InsuranceClaimsSkewSalting")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims = spark.read.parquet(DATA_PATH)

print("\n========== CLAIM TYPE DISTRIBUTION ==========")

claims.groupBy("claim_type").count().show()

print("\n========== BEFORE REPARTITIONING ==========")

(
    claims.withColumn("partition_id", F.spark_partition_id())
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
    .show()
)

print("\n========== SKEWED AGGREGATION ==========")

spark.sparkContext.setJobGroup(
    "skewed_aggregation",
    "Aggregation without salting",
)

start = time.perf_counter()

skewed_claims = claims.repartition(SHUFFLE_PARTITIONS, "claim_type")

skewed_result = skewed_claims.groupBy("claim_type").agg(
    F.count("*").alias("total_claims"),
    F.sum("claim_amount").alias("total_claim_amount"),
)

skewed_rows = skewed_result.collect()

elapsed = time.perf_counter() - start

print(f"Execution time without salting: {elapsed:.4f} seconds")

spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
spark.sparkContext.setLocalProperty("spark.job.description", None)

for row in skewed_rows:
    print(row)

print("\n========== SKEWED PARTITION DISTRIBUTION ==========")

(
    skewed_claims.withColumn("partition_id", F.spark_partition_id())
    .groupBy("partition_id", "claim_type")
    .count()
    .orderBy("partition_id")
    .show()
)

print("\n========== PHYSICAL EXECUTION PLAN ==========")

skewed_result.explain()

print("\n========== SALTED AGGREGATION ==========")

spark.sparkContext.setJobGroup(
    "salted_aggregation",
    "Aggregation with salting",
)

start = time.perf_counter()

salted_claims = claims.withColumn(
    "salt",
    F.when(
        F.col("claim_type") == "Motor",
        F.floor(F.rand(seed=42) * SALT_BUCKETS).cast("int"),
    ).otherwise(0),
).repartition(SHUFFLE_PARTITIONS, "claim_type", "salt")

# First aggregation: calculate results per salt bucket.
partial_result = salted_claims.groupBy("claim_type", "salt").agg(
    F.count("*").alias("partial_count"),
    F.sum("claim_amount").alias("partial_amount"),
)

# Second aggregation: combine the salt buckets.
salted_result = partial_result.groupBy("claim_type").agg(
    F.sum("partial_count").alias("total_claims"),
    F.sum("partial_amount").alias("total_claim_amount"),
)

salted_rows = salted_result.collect()

salted_elapsed = time.perf_counter() - start

spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
spark.sparkContext.setLocalProperty("spark.job.description", None)

for row in salted_rows:
    print(row)

print(f"Execution time with salting: {salted_elapsed:.4f} seconds")

print("\n========== SALTED PARTITION DISTRIBUTION ==========")

(
    salted_claims.withColumn("partition_id", F.spark_partition_id())
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
    .show()
)

print("\n========== SALTED EXECUTION PLAN ==========")

salted_result.explain()

print("\n========== RESULT VALIDATION ==========")

assert sorted(skewed_rows) == sorted(salted_rows)

print("Both aggregation results are identical!")

print("\n========== PERFORMANCE COMPARISON ==========")

print(f"Without salting: {elapsed:.4f} seconds")
print(f"With salting: {salted_elapsed:.4f} seconds")
print(f"Speedup: {elapsed / salted_elapsed:.2f}x")

input("\nInspect Spark UI at http://localhost:4040, then press Enter...")

spark.stop()
