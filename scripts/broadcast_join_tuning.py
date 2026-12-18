import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsBroadcastTuning")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims = spark.read.parquet("data/processed/claims_skewed")

customers = spark.read.csv(
    "data/customers_1000.csv",
    header=True,
    inferSchema=True,
)

print("\n========== DATASET SUMMARY ==========")
print(f"Total claims: {claims.count():,}")
print(f"Total customers: {customers.count():,}")

print("\n========== DEFAULT BROADCAST THRESHOLD ==========")
print(spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))


def execute_join(label, joined_df):
    print(f"\n========== {label} ==========")

    result = joined_df.agg(
        F.count("*").alias("total_claims"),
        F.sum("claim_amount").alias("total_claim_amount"),
        F.count("customer_name").alias("matched_customers"),
    )

    result.explain()

    spark.sparkContext.setJobGroup(label, label)

    start = time.perf_counter()

    rows = result.collect()

    elapsed = time.perf_counter() - start

    spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    spark.sparkContext.setLocalProperty("spark.job.description", None)

    print(rows[0])
    print(f"Execution time: {elapsed:.4f} seconds")

    return rows, elapsed


# Scenario 1: Automatic broadcast join.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)

automatic_rows, automatic_time = execute_join(
    "AUTOMATIC JOIN",
    claims.join(customers, "customer_id", "inner"),
)

# Scenario 2: Disable automatic broadcast.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

normal_rows, normal_time = execute_join(
    "SORT MERGE JOIN",
    claims.join(customers, "customer_id", "inner"),
)

# Scenario 3: Force broadcast despite the disabled threshold.
broadcast_rows, broadcast_time = execute_join(
    "FORCED BROADCAST JOIN",
    claims.join(F.broadcast(customers), "customer_id", "inner"),
)

print("\n========== RESULT VALIDATION ==========")

assert automatic_rows == normal_rows == broadcast_rows
assert broadcast_rows[0]["total_claims"] == 1_000_000

print("All join results are identical!")

print("\n========== PERFORMANCE COMPARISON ==========")

print(f"Automatic join: {automatic_time:.4f} seconds")
print(f"Sort merge join: {normal_time:.4f} seconds")
print(f"Forced broadcast join: {broadcast_time:.4f} seconds")
print(f"Broadcast speedup: {normal_time / broadcast_time:.2f}x")

input("\nInspect Spark UI at http://localhost:4040, then press Enter...")

spark.stop()
