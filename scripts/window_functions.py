from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def demonstrate_ranking(df):
    ranking_window = Window.partitionBy("claim_type").orderBy(
        F.col("claim_amount").desc()
    )

    row_number_window = ranking_window.orderBy(
        F.col("claim_amount").desc(),
        F.col("claim_id"),
    )

    ranked_df = (
        df.withColumn(
            "row_number",
            F.row_number().over(row_number_window),
        )
        .withColumn("rank", F.rank().over(ranking_window))
        .withColumn("dense_rank", F.dense_rank().over(ranking_window))
    )

    print("\n========== CLAIM RANKING ==========")

    ranked_df.select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "row_number",
        "rank",
        "dense_rank",
    ).orderBy("claim_type", "row_number").show(15)

    print("\n========== RANKING WITH TIED VALUES ==========")

    ranked_df.filter(
        (F.col("row_number") != F.col("rank")) | (F.col("rank") != F.col("dense_rank"))
    ).select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "row_number",
        "rank",
        "dense_rank",
    ).orderBy("claim_type", "row_number").show(10)

    return ranked_df


def demonstrate_top_n(ranked_df, n=5):
    top_claims = ranked_df.filter(F.col("row_number") <= n)

    print(f"\n========== TOP {n} CLAIMS PER CLAIM TYPE ==========")

    top_claims.select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "row_number",
    ).orderBy("claim_type", "row_number").show(n * 3)

    # Verify exactly N claims per claim type.
    counts = top_claims.groupBy("claim_type").count()

    counts.show()

    assert counts.count() == 3
    assert counts.filter(F.col("count") != n).count() == 0


def demonstrate_window_aggregations(df):
    claim_window = Window.partitionBy("claim_type")

    aggregated_df = (
        df.withColumn(
            "total_claim_amount",
            F.sum("claim_amount").over(claim_window),
        )
        .withColumn(
            "avg_claim_amount",
            F.round(F.avg("claim_amount").over(claim_window), 2),
        )
        .withColumn(
            "max_claim_amount",
            F.max("claim_amount").over(claim_window),
        )
    )

    print("\n========== WINDOW AGGREGATIONS ==========")

    aggregated_df.select(
        "claim_id",
        "claim_type",
        "claim_amount",
        "total_claim_amount",
        "avg_claim_amount",
        "max_claim_amount",
    ).show(10)


def demonstrate_running_total(df):
    running_window = (
        Window.partitionBy("claim_type")
        .orderBy("claim_date", "claim_id")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow,
        )
    )

    running_df = df.withColumn(
        "running_total",
        F.sum("claim_amount").over(running_window),
    )

    print("\n========== RUNNING TOTAL ==========")

    running_df.select(
        "claim_id",
        "claim_type",
        "claim_date",
        "claim_amount",
        "running_total",
    ).orderBy("claim_type", "claim_date", "claim_id").show(10)


def demonstrate_moving_average(df):
    row_window = (
        Window.partitionBy("claim_type")
        .orderBy("claim_date", "claim_id")
        .rowsBetween(-2, 0)
    )

    range_window = (
        Window.partitionBy("claim_type")
        .orderBy(F.datediff("claim_date", F.lit("1970-01-01")))
        .rangeBetween(-2, 0)
    )

    moving_df = df.withColumn(
        "three_row_avg",
        F.round(F.avg("claim_amount").over(row_window), 2),
    ).withColumn(
        "three_day_avg",
        F.round(F.avg("claim_amount").over(range_window), 2),
    )

    print("\n========== MOVING AVERAGE ==========")

    moving_df.select(
        "claim_id",
        "claim_type",
        "claim_date",
        "claim_amount",
        "three_row_avg",
        "three_day_avg",
    ).orderBy("claim_type", "claim_date", "claim_id").show(10)


def demonstrate_lag(df):
    claim_window = Window.partitionBy("claim_type").orderBy("claim_date", "claim_id")

    lag_df = df.withColumn(
        "previous_claim_amount",
        F.lag("claim_amount", 1).over(claim_window),
    ).withColumn(
        "amount_difference",
        F.col("claim_amount") - F.col("previous_claim_amount"),
    )

    print("\n========== LAG FUNCTION ==========")

    lag_df.select(
        "claim_id",
        "claim_type",
        "claim_date",
        "claim_amount",
        "previous_claim_amount",
        "amount_difference",
    ).orderBy("claim_type", "claim_date", "claim_id").show(10)


def main():
    spark = (
        SparkSession.builder.appName("InsuranceClaimsWindowFunctions")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        claims_df = spark.read.parquet("data/processed/claims_cleaned")

        eligible_claims_df = claims_df.filter(F.col("is_financially_eligible"))

        ranked_df = demonstrate_ranking(eligible_claims_df)

        demonstrate_top_n(ranked_df)

        demonstrate_window_aggregations(eligible_claims_df)

        demonstrate_running_total(eligible_claims_df)

        demonstrate_moving_average(eligible_claims_df)

        demonstrate_lag(eligible_claims_df)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
