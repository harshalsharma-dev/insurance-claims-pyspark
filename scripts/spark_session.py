from pyspark.sql import SparkSession


def main():
    # 1. Create SparkSession
    spark = (
        SparkSession.builder.appName("InsuranceClaimsAnalytics")
        .master("local[*]")
        .getOrCreate()
    )

    # 2. Configure Spark logging
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("INSURANCE CLAIMS ANALYTICS")
    print("=" * 60)

    # 3. Display Spark information
    print("\nSpark Session Created Successfully!")
    print("Spark Version:", spark.version)
    print("Application Name:", spark.sparkContext.appName)
    print("Master:", spark.sparkContext.master)

    # 4. Read insurance claims CSV
    claims_df = spark.read.csv("data/sample_claims.csv", header=True, inferSchema=True)

    # 5. Inspect DataFrame schema
    print("\n--- Insurance Claims Schema ---")
    claims_df.printSchema()

    # 6. Display first five records
    print("\n--- First Five Insurance Claims ---")
    claims_df.show(5)

    # 7. Demonstrate a transformation
    print("\n--- High-Value Claims ---")

    high_value_claims = claims_df.filter(claims_df.claim_amount > 50000)

    high_value_claims.show()

    # 8. Chain multiple transformations
    print("\n--- Approved High-Value Claims ---")

    approved_high_value_claims = (
        claims_df.filter(claims_df.claim_amount > 50000)
        .filter(claims_df.claim_status == "Approved")
        .select("claim_id", "claim_type", "claim_amount", "claim_status")
    )

    approved_high_value_claims.show()

    # 9. Inspect Spark's physical execution plan
    print("\n--- Physical Execution Plan ---")

    approved_high_value_claims.explain()

    # 10. Demonstrate lazy evaluation
    print("\n--- Lazy Evaluation Demonstration ---")

    lazy_df = claims_df.filter(claims_df.claim_amount > 50000)

    print("Transformation defined.")
    print("No action executed yet.")

    input("\nCheck Spark UI Jobs tab before the action. " "Press Enter to continue...")

    # 11. Execute an action
    print("\nExecuting count() action...")

    total_high_value_claims = lazy_df.count()

    print("Total High-Value Claims:", total_high_value_claims)
    print("Action completed successfully.")

    # 12. Keep Spark application running for UI inspection
    input(
        "\nInspect Spark UI at http://localhost:4040. " "Press Enter to stop Spark..."
    )

    # 13. Stop SparkSession
    spark.stop()
    print("\nSparkSession stopped successfully.")


if __name__ == "__main__":
    main()
