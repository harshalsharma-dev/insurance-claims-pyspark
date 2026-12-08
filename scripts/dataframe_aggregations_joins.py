from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    # 1. Create SparkSession
    spark = (
        SparkSession.builder.appName("InsuranceClaimsAggregations")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 2. Load claims dataset
    claims_df = spark.read.csv(
        "data/claims_2000.csv",
        header=True,
        inferSchema=True,
    )

    print("\n========== CLAIMS DATASET ==========")
    claims_df.show()

    print("\n========== DATASET SCHEMA ==========")
    claims_df.printSchema()

    # 3. Group claims by claim type with multiple aggregations
    print("\n========== CLAIM AGGREGATION BY TYPE ==========")

    claims_by_type = (
        claims_df.groupBy("claim_type")
        .agg(
            F.count("claim_id").alias("total_claims"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.avg("claim_amount").alias("average_claim_amount"),
            F.min("claim_amount").alias("minimum_claim_amount"),
            F.max("claim_amount").alias("maximum_claim_amount"),
        )
        .orderBy("claim_type")
    )

    claims_by_type.show()

    # 4. Load customer reference dataset
    print("\n========== CUSTOMER REFERENCE DATASET ==========")

    customers_df = spark.read.csv(
        "data/customers_1000.csv",
        header=True,
        inferSchema=True,
    )

    customers_df.show()
    customers_df.printSchema()

    # 5. Inner Join
    print("\n========== INNER JOIN ==========")

    inner_join_df = claims_df.join(
        customers_df,
        on="customer_id",
        how="inner",
    )

    inner_join_df.show()

    print("Claims count:", claims_df.count())
    print("Customers count:", customers_df.count())
    print("Inner join count:", inner_join_df.count())

    # 6. Left Join
    print("\n========== LEFT JOIN ==========")

    left_join_df = claims_df.join(
        customers_df,
        on="customer_id",
        how="left",
    )

    left_join_df.show()

    print("Left join count:", left_join_df.count())

    print("\n========== LEFT JOIN NULL RECORDS ==========")

    left_join_df.filter(F.col("customer_name").isNull()).show()

    # 7. Right Join
    print("\n========== RIGHT JOIN ==========")

    right_join_df = claims_df.join(
        customers_df,
        on="customer_id",
        how="right",
    )

    right_join_df.show()

    print("Right join count:", right_join_df.count())

    print("\n========== RIGHT JOIN NULL RECORDS ==========")

    right_join_df.filter(F.col("claim_id").isNull()).show()

    # 8. Full Outer Join
    print("\n========== FULL OUTER JOIN ==========")

    full_outer_df = claims_df.join(
        customers_df,
        on="customer_id",
        how="full_outer",
    )

    full_outer_df.show()

    print("Full outer join count:", full_outer_df.count())

    print("\n========== FULL OUTER JOIN NULL RECORDS ==========")

    full_outer_df.filter(
        F.col("claim_id").isNull() | F.col("customer_name").isNull()
    ).show()

    # 9. Compare join row counts
    print("\n========== JOIN ROW COUNT COMPARISON ==========")

    print("Original claims:", claims_df.count())
    print("Original customers:", customers_df.count())
    print("Inner join:", inner_join_df.count())
    print("Left join:", left_join_df.count())
    print("Right join:", right_join_df.count())
    print("Full outer join:", full_outer_df.count())

    # 10. Inspect join execution plan
    print("\n========== JOIN EXECUTION PLAN ==========")

    inner_join_df.explain(mode="formatted")

    # 11. Sort claims by amount
    print("\n========== CLAIMS SORTED BY AMOUNT ==========")

    sorted_claims_df = claims_df.orderBy(F.col("claim_amount").desc())

    sorted_claims_df.show()

    # 12. Sort claims by priority and amount
    print("\n========== CLAIMS SORTED BY PRIORITY AND AMOUNT ==========")

    priority_order_df = claims_df.withColumn(
        "priority_order",
        F.when(F.col("priority") == "High", 1)
        .when(F.col("priority") == "Medium", 2)
        .otherwise(3),
    )

    priority_order_df = priority_order_df.orderBy(
        F.col("priority_order").asc(),
        F.col("claim_amount").desc(),
    ).drop("priority_order")

    priority_order_df.show()

    # 13. Business analysis: Claim exposure by city
    print("\n========== CLAIM EXPOSURE BY CITY ==========")

    claims_with_customers_df = claims_df.join(
        customers_df,
        on="customer_id",
        how="left",
    ).withColumn(
        "city",
        F.coalesce(F.col("city"), F.lit("Unknown")),
    )

    city_analysis_df = (
        claims_with_customers_df.groupBy("city")
        .agg(
            F.count("claim_id").alias("total_claims"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.round(F.avg("claim_amount"), 2).alias("average_claim_amount"),
        )
        .orderBy(F.col("total_claim_amount").desc())
    )

    city_analysis_df.show()

    spark.stop()


if __name__ == "__main__":
    main()
