from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TOTAL_CLAIMS = 1_000_000
OUTPUT_PATH = "data/processed/claims_skewed"

spark = (
    SparkSession.builder.appName("GenerateSkewedClaims")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

claims = spark.range(TOTAL_CLAIMS, numPartitions=8)

claims = claims.select(
    F.format_string("CLM%07d", F.col("id") + 1).alias("claim_id"),
    F.format_string("CUST%04d", (F.col("id") % 1000) + 1).alias("customer_id"),
    F.when(F.col("id") % 100 < 90, "Motor")
    .when(F.col("id") % 100 < 97, "Health")
    .otherwise("Property")
    .alias("claim_type"),
    (F.rand(seed=42) * 490000 + 10000).cast("int").alias("claim_amount"),
    F.element_at(
        F.array(
            F.lit("Submitted"),
            F.lit("Under Review"),
            F.lit("Approved"),
            F.lit("Rejected"),
            F.lit("Settled"),
        ),
        (F.col("id") % 5 + 1).cast("int"),
    ).alias("claim_status"),
    F.element_at(
        F.array(F.lit("Low"), F.lit("Medium"), F.lit("High")),
        (F.col("id") % 3 + 1).cast("int"),
    ).alias("priority"),
)

claims.write.mode("overwrite").parquet(OUTPUT_PATH)

claims = spark.read.parquet(OUTPUT_PATH)

print("\n========== DATASET SUMMARY ==========")
print(f"Total claims: {claims.count():,}")
print(f"Output path: {OUTPUT_PATH}")

print("\n========== SAMPLE CLAIMS ==========")
claims.show(5, truncate=False)

print("\n========== CLAIM TYPE DISTRIBUTION ==========")

(
    claims.groupBy("claim_type")
    .agg(F.count("*").alias("total_claims"))
    .withColumn(
        "percentage",
        F.round(F.col("total_claims") * 100 / TOTAL_CLAIMS, 2),
    )
    .orderBy(F.desc("total_claims"))
    .show()
)

spark.stop()
