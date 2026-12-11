from data_transformations import transform_claims, transform_customers
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def clean_claims(df):
    original_count = df.count()

    # Remove exact duplicate records.
    df = df.dropDuplicates()
    distinct_count = df.count()

    # Reject records with missing mandatory identifiers.
    df = df.na.drop(subset=["claim_id", "customer_id"])
    valid_keys_count = df.count()

    # Fill missing descriptive values.
    df = df.na.fill(
        {
            "claim_status": "Unknown",
            "priority": "Unknown",
        }
    )

    # Preserve missing amounts with an explicit flag.
    df = df.withColumn(
        "is_claim_amount_missing",
        F.col("claim_amount").isNull(),
    )

    print("\n========== CLAIM CLEANING SUMMARY ==========")
    print(f"Original claims: {original_count}")
    print(f"Exact duplicates removed: {original_count - distinct_count}")
    print(f"Missing key records removed: {distinct_count - valid_keys_count}")
    print(f"Retained claims: {valid_keys_count}")

    return df


def clean_customers(df):
    original_count = df.count()

    # Remove exact duplicates.
    df = df.dropDuplicates()
    distinct_count = df.count()

    # Customer ID is mandatory.
    df = df.na.drop(subset=["customer_id"])
    valid_keys_count = df.count()

    # Fill missing descriptive information.
    df = df.na.fill(
        {
            "customer_name": "Unknown",
            "city": "Unknown",
        }
    )

    # Demonstrate business-key deduplication count.
    business_key_count = df.dropDuplicates(["customer_id"]).count()

    # Prefer records containing more complete information.
    df = df.withColumn(
        "completeness_score",
        F.when(F.col("customer_name") != "Unknown", 1).otherwise(0)
        + F.when(F.col("city") != "Unknown", 1).otherwise(0),
    )

    # Select a complete record using deterministic ordering.
    df = (
        df.groupBy("customer_id")
        .agg(
            F.max(
                F.struct(
                    "completeness_score",
                    "customer_name",
                    "city",
                )
            ).alias("selected_record")
        )
        .select(
            "customer_id",
            "selected_record.customer_name",
            "selected_record.city",
        )
    )

    final_count = df.count()

    assert final_count == business_key_count

    print("\n========== CUSTOMER CLEANING SUMMARY ==========")
    print(f"Original customers: {original_count}")
    print(f"Exact duplicates removed: {original_count - distinct_count}")
    print(f"Missing key records removed: {distinct_count - valid_keys_count}")
    print(f"Business duplicates removed: {valid_keys_count - final_count}")
    print(f"Final customers: {final_count}")

    return df


def isolate_conflicting_claims(df):
    original_count = df.count()

    # Identify claim IDs associated with multiple records.
    conflicting_keys = (
        df.groupBy("claim_id").count().filter(F.col("count") > 1).select("claim_id")
    )

    # Quarantine all records associated with conflicting claim IDs.
    conflicting_claims = df.join(
        conflicting_keys,
        on="claim_id",
        how="inner",
    )

    # Retain only claims with unique business keys.
    unique_claims = df.join(
        conflicting_keys,
        on="claim_id",
        how="left_anti",
    )

    conflict_key_count = conflicting_keys.count()
    conflict_row_count = conflicting_claims.count()
    unique_count = unique_claims.count()

    # Validate row reconciliation and business-key uniqueness.
    assert original_count == unique_count + conflict_row_count

    assert unique_claims.select("claim_id").distinct().count() == unique_count

    print("\n========== CLAIM BUSINESS-KEY VALIDATION ==========")
    print(f"Input claims: {original_count}")
    print(f"Conflicting claim IDs: {conflict_key_count}")
    print(f"Quarantined claim rows: {conflict_row_count}")
    print(f"Unique retained claims: {unique_count}")

    return unique_claims, conflicting_claims


def validate_data(claims_df, customers_df):
    # Mandatory identifiers must not be null.
    assert (
        claims_df.filter(
            F.col("claim_id").isNull() | F.col("customer_id").isNull()
        ).count()
        == 0
    )

    # Customer descriptive fields must not be null.
    assert (
        customers_df.filter(
            F.col("customer_name").isNull() | F.col("city").isNull()
        ).count()
        == 0
    )

    assert (
        claims_df.filter(
            ~F.col("claim_type").isin("Motor", "Health", "Property")
            | F.col("claim_type").isNull()
        ).count()
        == 0
    )

    assert claims_df.filter(F.col("claim_date").isNull()).count() == 0

    print("\nAll cleaning validations passed!")


def save_cleaned_datasets(spark, claims_df, customers_df, conflicts_df):
    datasets = {
        "claims_cleaned": claims_df,
        "customers_cleaned": customers_df,
        "claims_quarantined": conflicts_df,
    }

    print("\n========== PARQUET PERSISTENCE ==========")

    for name, df in datasets.items():
        path = f"data/processed/{name}"

        df.write.mode("overwrite").parquet(path)

        saved_df = spark.read.parquet(path)

        saved_count = saved_df.count()

        assert saved_count == df.count()
        assert saved_df.schema.simpleString() == df.schema.simpleString()

        print(f"{name}: {saved_count} rows saved and verified")


def main():
    spark = (
        SparkSession.builder.appName("InsuranceClaimsCleaningPipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        claims_df = spark.read.csv(
            "data/claims_messy.csv",
            header=True,
            inferSchema=True,
        )

        customers_df = spark.read.csv(
            "data/customers_messy.csv",
            header=True,
            inferSchema=True,
        )

        claims_clean_df = transform_claims(clean_claims(claims_df))

        claims_clean_df, conflicting_claims_df = isolate_conflicting_claims(
            claims_clean_df
        )

        customers_clean_df = transform_customers(clean_customers(customers_df))

        validate_data(
            claims_clean_df,
            customers_clean_df,
        )

        save_cleaned_datasets(
            spark,
            claims_clean_df,
            customers_clean_df,
            conflicting_claims_df,
        )

        print("\nCleaning pipeline completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
