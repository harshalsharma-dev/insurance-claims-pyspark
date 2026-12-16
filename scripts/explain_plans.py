from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsExplainPlans")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read cleaned Parquet datasets.
claims_df = spark.read.parquet("data/processed/claims_cleaned")
customers_df = spark.read.parquet("data/processed/customers_cleaned")


# PIPELINE 1: Claims filtering.
filtered_claims = claims_df.filter(F.col("claim_status") == "Approved").select(
    "claim_id", "customer_id", "claim_type", "claim_amount"
)

print("\n========== PIPELINE 1: CLAIMS FILTERING ==========")
filtered_claims.explain()


# PIPELINE 2: Claims aggregation.
claims_by_type = claims_df.groupBy("claim_type").agg(
    F.count("*").alias("total_claims"),
    F.sum("claim_amount").alias("total_claim_amount"),
    F.avg("claim_amount").alias("average_claim_amount"),
)

print("\n========== PIPELINE 2: CLAIMS AGGREGATION ==========")
claims_by_type.explain()


# PIPELINE 3: Customer exposure by city.
customer_exposure = (
    claims_df.join(customers_df, on="customer_id", how="inner")
    .groupBy("city")
    .agg(
        F.count("claim_id").alias("total_claims"),
        F.sum("claim_amount").alias("total_claim_amount"),
    )
)

print("\n========== PIPELINE 3: CUSTOMER EXPOSURE ==========")
customer_exposure.explain()


# Execute all pipelines.
print("\n========== EXECUTION RESULTS ==========")

print("\nApproved claims:", filtered_claims.count())
claims_by_type.show()
customer_exposure.show()

spark.stop()
