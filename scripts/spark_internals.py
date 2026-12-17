from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsInternals")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims_df = spark.read.parquet("data/processed/claims_cleaned")

# Catalyst optimization demonstration.
optimized_claims = (
    claims_df.withColumn("review_threshold", F.lit(20000) + F.lit(30000))
    .filter(F.col("claim_status") == "Approved")
    .filter(F.col("claim_amount") > F.col("review_threshold"))
    .select("claim_id", "claim_type", "claim_amount", "review_threshold")
)

print("\n========== CATALYST OPTIMIZER ==========")

optimized_claims.explain(True)

print("\n========== QUERY RESULTS ==========")

optimized_claims.show(10)

print("\n========== TUNGSTEN CODE GENERATION ==========")

print(
    "Whole-stage code generation:",
    spark.conf.get("spark.sql.codegen.wholeStage"),
)

print(
    "Off-heap memory enabled:",
    spark.sparkContext.getConf().get("spark.memory.offHeap.enabled", "false"),
)

optimized_claims.explain(mode="codegen")


print("\n========== SPARK EXECUTION MODEL ==========")

# Disable AQE temporarily for predictable stage comparison.
original_aqe = spark.conf.get("spark.sql.adaptive.enabled")
original_shuffle = spark.conf.get("spark.sql.shuffle.partitions")

spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "8")

sc = spark.sparkContext

# Pipeline 1: Narrow transformations.
narrow_df = claims_df.filter(F.col("claim_status") == "Approved").select(
    "claim_id", "claim_type", "claim_amount"
)

print("\n========== NARROW TRANSFORMATIONS ==========")

narrow_df.explain()

sc.setJobGroup("narrow_pipeline", "Narrow Claims Pipeline")

narrow_results = narrow_df.collect()

print("Total approved claims:", len(narrow_results))

(
    sc.clearJobGroup()
    if hasattr(sc, "clearJobGroup")
    else sc.setLocalProperty("spark.jobGroup.id", None)
)

# Pipeline 2: Wide transformation.
wide_df = narrow_df.groupBy("claim_type").agg(
    F.count("*").alias("total_claims"),
    F.sum("claim_amount").alias("total_amount"),
)

print("\n========== WIDE TRANSFORMATIONS ==========")

wide_df.explain()

sc.setJobGroup("wide_pipeline", "Wide Claims Aggregation")

wide_results = wide_df.collect()

for row in wide_results:
    print(row)

# Restore original configuration.
spark.conf.set("spark.sql.adaptive.enabled", original_aqe)
spark.conf.set("spark.sql.shuffle.partitions", original_shuffle)

print("\nSpark UI:", sc.uiWebUrl)

input("\nInspect Spark UI and press Enter to stop...")


spark.stop()
