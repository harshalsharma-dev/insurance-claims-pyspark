import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)


def main():
    # 1. Create SparkSession
    spark = (
        SparkSession.builder.appName("InsuranceClaimsDataFrameBasics")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("INSURANCE CLAIMS - DATAFRAME BASICS")
    print("=" * 60)

    # 2. Define CSV file path
    csv_path = "data/sample_claims.csv"

    # 3. Load DataFrame using inferred schema
    print("\n--- DataFrame with Inferred Schema ---")

    start_time = time.perf_counter()

    inferred_df = spark.read.csv(
        csv_path,
        header=True,
        inferSchema=True,
    )

    inferred_load_time = time.perf_counter() - start_time

    inferred_df.printSchema()
    inferred_df.show()

    print(f"Inferred Schema Load Time: {inferred_load_time:.6f} seconds")

    # 4. Define explicit schema
    claims_schema = StructType(
        [
            StructField("claim_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("claim_type", StringType(), False),
            StructField("claim_amount", DecimalType(12, 2), False),
            StructField("claim_status", StringType(), False),
            StructField("priority", StringType(), False),
        ]
    )

    # 5. Load DataFrame using explicit schema
    print("\n--- DataFrame with Explicit Schema ---")

    start_time = time.perf_counter()

    explicit_df = spark.read.csv(
        csv_path,
        header=True,
        schema=claims_schema,
    )

    explicit_load_time = time.perf_counter() - start_time

    explicit_df.printSchema()
    explicit_df.show()

    print(f"Explicit Schema Load Time: {explicit_load_time:.6f} seconds")

    # 6. Compare loading times
    print("\n--- Schema Loading Time Comparison ---")

    print(f"Inferred Schema: {inferred_load_time:.6f} seconds")
    print(f"Explicit Schema: {explicit_load_time:.6f} seconds")

    # 7. Compare DataFrame schemas
    print("\n--- Schema Comparison ---")

    print("Inferred Schema:")
    print(inferred_df.schema)

    print("\nExplicit Schema:")
    print(explicit_df.schema)

    # 9. Select specific columns
    print("\n--- Selected Claim Columns ---")

    selected_df = explicit_df.select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "priority",
    )

    selected_df.show()

    # 10. Filter high-priority claims
    print("\n--- High Priority Claims ---")

    high_priority_df = explicit_df.filter(explicit_df.priority == "High")

    high_priority_df.show()

    # 11. Use where() as an alternative to filter()
    print("\n--- Approved Claims Using where() ---")

    approved_df = explicit_df.where(explicit_df.claim_status == "Approved")

    approved_df.show()

    # 12. Add priority multiplier
    print("\n--- Claims with Priority Multiplier ---")

    claims_with_multiplier = explicit_df.withColumn(
        "priority_multiplier",
        F.when(
            F.col("priority") == "High",
            F.lit("1.50").cast(DecimalType(3, 2)),
        )
        .when(
            F.col("priority") == "Medium",
            F.lit("1.20").cast(DecimalType(3, 2)),
        )
        .otherwise(
            F.lit("1.00").cast(DecimalType(3, 2)),
        ),
    )

    claims_with_multiplier.show()

    # 13. Calculate estimated reserve
    print("\n--- Claims with Estimated Reserve ---")

    claims_with_reserve = claims_with_multiplier.withColumn(
        "estimated_reserve",
        F.col("claim_amount") * F.col("priority_multiplier"),
    )

    claims_with_reserve.show()

    # 14. Create claim category
    print("\n--- Claims with Derived Category ---")

    claims_with_category = claims_with_reserve.withColumn(
        "claim_category",
        F.concat_ws(
            " - ",
            F.col("claim_type"),
            F.col("priority"),
        ),
    )

    claims_with_category.show()

    # 15. Rename columns using alias()
    print("\n--- Renamed Columns ---")

    renamed_df = claims_with_category.select(
        F.col("claim_id").alias("insurance_claim_id"),
        F.col("claim_amount").alias("original_amount"),
        F.col("estimated_reserve"),
        F.col("claim_category"),
    )

    renamed_df.show()

    # 16. Remove unnecessary columns using drop()
    print("\n--- Final Selected DataFrame ---")

    final_df = claims_with_category.drop(
        "priority_multiplier",
        "claim_category",
    )

    final_df.show()

    # 17. Explore DataFrame schema
    print("\n--- Final DataFrame Schema ---")
    final_df.printSchema()

    # 18. Generate descriptive statistics
    print("\n--- Claim Amount Statistics ---")
    final_df.describe("claim_amount", "estimated_reserve").show()

    # 19. Answer a business question
    # Question: Which approved claims have amounts above 20000?

    print("\n--- Approved Claims Above 20000 ---")

    business_query_df = final_df.filter(
        (F.col("claim_status") == "Approved") & (F.col("claim_amount") > 20000)
    ).select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "estimated_reserve",
    )

    business_query_df.show()

    # 20. Inspect logical and physical execution plans
    print("\n--- Catalyst Execution Plan ---")
    business_query_df.explain(mode="extended")

    # 21. Stop SparkSession
    spark.stop()
    print("\nSparkSession stopped successfully.")


if __name__ == "__main__":
    main()
