import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsCaching")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims_df = spark.read.parquet("data/processed/claims_cleaned")

approved_claims = claims_df.filter(F.col("claim_status") == "Approved")


def run_analytics(df):
    # Operation 1: Claim type analysis.
    df.groupBy("claim_type").agg(F.sum("claim_amount").alias("total_amount")).collect()

    # Operation 2: Priority analysis.
    df.groupBy("priority").count().collect()

    # Operation 3: Customer exposure.
    df.groupBy("customer_id").agg(F.sum("claim_amount").alias("total_amount")).collect()


# Warm up Spark to reduce startup overhead.
run_analytics(approved_claims)

print("\n========== WITHOUT CACHING ==========")

approved_claims.explain()

start = time.perf_counter()
run_analytics(approved_claims)
uncached_time = time.perf_counter() - start

print(f"Uncached execution time: {uncached_time:.4f} seconds")


print("\n========== WITH CACHING ==========")

start = time.perf_counter()

approved_claims.cache()

# Materialize the cache.
approved_claims.count()

cache_time = time.perf_counter() - start

# approved_claims.explain()

approved_claims.groupBy("claim_type").agg(
    F.sum("claim_amount").alias("total_amount")
).explain()

start = time.perf_counter()
run_analytics(approved_claims)
cached_time = time.perf_counter() - start

print(f"Cache materialization time: {cache_time:.4f} seconds")
print(f"Cached execution time: {cached_time:.4f} seconds")


print("\n========== PERFORMANCE COMPARISON ==========")

total_cached_time = cache_time + cached_time
speedup = uncached_time / cached_time

print(f"Without caching: {uncached_time:.4f} seconds")
print(f"With caching (reuse only): {cached_time:.4f} seconds")
print(f"With caching (including setup): {total_cached_time:.4f} seconds")
print(f"Reuse speedup: {speedup:.2f}x")
print(f"Storage level: {approved_claims.storageLevel}")

# Release cached resources.
approved_claims.unpersist()

print(f"Is cached after unpersist: {approved_claims.is_cached}")

spark.stop()
