from pyspark.sql import functions as F


def transform_claims(df):
    amount = F.col("claim_amount")
    claim_date = F.col("claim_date")

    return (
        df.withColumn(
            "claim_type",
            F.initcap(F.trim(F.lower("claim_type"))),
        )
        .withColumn(
            "claim_id",
            F.upper(F.trim("claim_id")),
        )
        .withColumn(
            "claim_date",
            F.when(
                claim_date.rlike(r"^\d{4}-\d{2}-\d{2}$"),
                F.to_date(claim_date, "yyyy-MM-dd"),
            ).otherwise(
                F.to_date(
                    F.regexp_replace(claim_date, "/", "-"),
                    "dd-MM-yyyy",
                )
            ),
        )
        .withColumn(
            "claim_month",
            F.date_format("claim_date", "yyyy-MM"),
        )
        .withColumn(
            "is_financially_eligible",
            amount.isNotNull() & (amount > 0),
        )
    )


def transform_customers(df):
    return df.withColumn(
        "city",
        F.initcap(F.regexp_replace(F.trim("city"), r"\s+", " ")),
    )
