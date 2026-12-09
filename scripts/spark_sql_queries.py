from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    # 1. Create SparkSession
    spark = (
        SparkSession.builder.appName("InsuranceClaimsSparkSQL")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("INSURANCE CLAIMS - SPARK SQL")
    print("=" * 60)

    # 2. Load datasets
    claims_df = spark.read.csv(
        "data/claims_2000.csv",
        header=True,
        inferSchema=True,
    )

    customers_df = spark.read.csv(
        "data/customers_1000.csv",
        header=True,
        inferSchema=True,
    )

    print("\n========== DATASET COUNTS ==========")
    print("Claims:", claims_df.count())
    print("Customers:", customers_df.count())

    # 3. Register temporary views
    claims_df.createOrReplaceTempView("claims")
    customers_df.createOrReplaceTempView("customers")

    print("\n========== SPARK CATALOG ==========")

    for table in spark.catalog.listTables():
        print(f"Name: {table.name}, Type: {table.tableType}")

    # 4. DataFrame API aggregation
    print("\n========== DATAFRAME API AGGREGATION ==========")

    claims_by_type_df = (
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

    claims_by_type_df.show()

    # 5. Equivalent Spark SQL aggregation
    print("\n========== SPARK SQL AGGREGATION ==========")

    claims_by_type_sql = spark.sql("""
        SELECT
            claim_type,
            COUNT(claim_id) AS total_claims,
            SUM(claim_amount) AS total_claim_amount,
            AVG(claim_amount) AS average_claim_amount,
            MIN(claim_amount) AS minimum_claim_amount,
            MAX(claim_amount) AS maximum_claim_amount
        FROM claims
        GROUP BY claim_type
        ORDER BY claim_type
        """)

    claims_by_type_sql.show()

    # 6. Compare DataFrame and SQL aggregation results
    print("\n========== AGGREGATION RESULT COMPARISON ==========")

    dataframe_difference = claims_by_type_df.exceptAll(claims_by_type_sql)

    sql_difference = claims_by_type_sql.exceptAll(claims_by_type_df)

    if dataframe_difference.count() == 0 and sql_difference.count() == 0:
        print("SUCCESS: DataFrame and SQL aggregation results match.")
    else:
        print("ERROR: Aggregation results do not match.")

    # 7. Compare execution plans
    print("\n========== DATAFRAME AGGREGATION PLAN ==========")

    claims_by_type_df.explain(mode="formatted")

    print("\n========== SQL AGGREGATION PLAN ==========")

    claims_by_type_sql.explain(mode="formatted")

    # 8. DataFrame API: Claim exposure by city
    print("\n========== DATAFRAME CITY ANALYSIS ==========")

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

    # 9. Equivalent SQL JOIN and GROUP BY
    print("\n========== SQL CITY ANALYSIS ==========")

    city_analysis_sql = spark.sql("""
        SELECT
            COALESCE(c.city, 'Unknown') AS city,
            COUNT(cl.claim_id) AS total_claims,
            SUM(cl.claim_amount) AS total_claim_amount,
            ROUND(AVG(cl.claim_amount), 2) AS average_claim_amount
        FROM claims cl
        LEFT JOIN customers c
            ON cl.customer_id = c.customer_id
        GROUP BY COALESCE(c.city, 'Unknown')
        ORDER BY total_claim_amount DESC
        """)

    city_analysis_sql.show()

    # 10. Compare SQL JOIN and DataFrame JOIN results
    print("\n========== CITY ANALYSIS COMPARISON ==========")

    dataframe_difference = city_analysis_df.exceptAll(city_analysis_sql)

    sql_difference = city_analysis_sql.exceptAll(city_analysis_df)

    if dataframe_difference.count() == 0 and sql_difference.count() == 0:
        print("SUCCESS: SQL JOIN and DataFrame JOIN results match.")
    else:
        print("ERROR: City analysis results do not match.")

    # 11. Inspect SQL JOIN execution plan
    print("\n========== SQL JOIN EXECUTION PLAN ==========")

    city_analysis_sql.explain(mode="formatted")

    spark.stop()


if __name__ == "__main__":
    main()
