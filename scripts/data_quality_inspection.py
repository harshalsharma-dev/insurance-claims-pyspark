from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("InsuranceClaimsDataCleaning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read messy insurance datasets.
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

# Cache datasets because multiple inspection actions
# will reuse the same DataFrames.
claims_df.cache()
customers_df.cache()

claims_count = claims_df.count()
customers_count = customers_df.count()

print("\n========== ORIGINAL DATASET COUNTS ==========")

print(f"Total claims: {claims_count}")
print(f"Total customers: {customers_count}")

print("\n========== CLAIMS SCHEMA ==========")

claims_df.printSchema()

print("\n========== CUSTOMERS SCHEMA ==========")

customers_df.printSchema()

print("\n========== SAMPLE CLAIMS ==========")

claims_df.show(10, truncate=False)

print("\n========== SAMPLE CUSTOMERS ==========")

customers_df.show(10, truncate=False)


# Count missing values in every column.
def inspect_nulls(df):
    df.select(
        [
            F.count(F.when(F.col(column).isNull(), 1)).alias(column)
            for column in df.columns
        ]
    ).show(truncate=False)


print("\n========== CLAIMS NULL COUNTS ==========")

inspect_nulls(claims_df)

print("\n========== CUSTOMERS NULL COUNTS ==========")

inspect_nulls(customers_df)


# Identify exact duplicate rows.
print("\n========== EXACT DUPLICATE INSPECTION ==========")

unique_claims_count = claims_df.dropDuplicates().count()

unique_customers_count = customers_df.dropDuplicates().count()

print(f"Original claims: {claims_count}")
print(f"Unique claims: {unique_claims_count}")
print(f"Exact duplicate claims: {claims_count - unique_claims_count}")

print(f"Original customers: {customers_count}")
print(f"Unique customers: {unique_customers_count}")
print(f"Exact duplicate customers: {customers_count - unique_customers_count}")


# Identify duplicate business keys.
print("\n========== DUPLICATE CLAIM IDS ==========")

duplicate_claim_ids = (
    claims_df.filter(F.col("claim_id").isNotNull())
    .groupBy("claim_id")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.col("count").desc(), "claim_id")
)

duplicate_claim_ids.show(10, truncate=False)

print(f"Repeated claim IDs: {duplicate_claim_ids.count()}")


print("\n========== DUPLICATE CUSTOMER IDS ==========")

duplicate_customer_ids = (
    customers_df.filter(F.col("customer_id").isNotNull())
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.col("count").desc(), "customer_id")
)

duplicate_customer_ids.show(10, truncate=False)

print(f"Repeated customer IDs: {duplicate_customer_ids.count()}")


# Inspect invalid claim amounts.
print("\n========== INVALID CLAIM AMOUNTS ==========")

invalid_amounts = claims_df.filter(F.col("claim_amount") <= 0)

invalid_amounts.show(10, truncate=False)

print(f"Invalid claim amounts: {invalid_amounts.count()}")


# Inspect inconsistent claim types.
print("\n========== DISTINCT CLAIM TYPES ==========")

(
    claims_df.groupBy("claim_type")
    .count()
    .orderBy(F.col("count").desc())
    .show(30, truncate=False)
)


# Inspect claim statuses.
print("\n========== DISTINCT CLAIM STATUSES ==========")

(
    claims_df.groupBy("claim_status")
    .count()
    .orderBy(F.col("count").desc())
    .show(truncate=False)
)


# Inspect priorities.
print("\n========== DISTINCT PRIORITIES ==========")

(
    claims_df.groupBy("priority")
    .count()
    .orderBy(F.col("count").desc())
    .show(truncate=False)
)


# Inspect inconsistent city formatting.
print("\n========== CITY FORMATTING ISSUES ==========")

(
    customers_df.filter(
        F.col("city").isNotNull() & (F.col("city") != F.initcap(F.trim(F.col("city"))))
    )
    .select("customer_id", "city")
    .show(20, truncate=False)
)


# Identify different date formats.
print("\n========== CLAIM DATE FORMATS ==========")

date_formats_df = claims_df.withColumn(
    "detected_format",
    F.when(
        F.col("claim_date").rlike(r"^\d{4}-\d{2}-\d{2}$"),
        "yyyy-MM-dd",
    )
    .when(
        F.col("claim_date").rlike(r"^\d{2}/\d{2}/\d{4}$"),
        "dd/MM/yyyy",
    )
    .when(
        F.col("claim_date").rlike(r"^\d{2}-\d{2}-\d{4}$"),
        "dd-MM-yyyy",
    )
    .otherwise("Unknown"),
)

(date_formats_df.groupBy("detected_format").count().show(truncate=False))

print("\n========== DROP ALL ROWS CONTAINING NULLS ==========")

complete_claims_df = claims_df.na.drop()

complete_claims_count = complete_claims_df.count()

print(f"Original claims: {claims_count}")
print(f"Complete claims: {complete_claims_count}")
print(f"Rows removed: {claims_count - complete_claims_count}")


print("\n========== DROP MISSING BUSINESS KEYS ==========")

required_claim_columns = [
    "claim_id",
    "customer_id",
]

rejected_claims_df = claims_df.filter(
    F.col("claim_id").isNull() | F.col("customer_id").isNull()
)

claims_clean_df = claims_df.na.drop(subset=required_claim_columns)

rejected_claims_count = rejected_claims_df.count()
valid_keys_count = claims_clean_df.count()

print(f"Original claims: {claims_count}")
print(f"Claims with valid keys: {valid_keys_count}")
print(f"Rejected claims: {rejected_claims_count}")

rejected_claims_df.show(10, truncate=False)

assert claims_count == (valid_keys_count + rejected_claims_count)


print("\n========== NULL THRESHOLD DEMONSTRATION ==========")

threshold_claims_df = claims_df.na.drop(thresh=6)

threshold_claims_count = threshold_claims_df.count()

print(f"Original claims: {claims_count}")
print(f"Claims with at least 6 non-null values: {threshold_claims_count}")
print(f"Rows removed: {claims_count - threshold_claims_count}")

print("\n========== FILL MISSING CLAIM VALUES ==========")

claims_clean_df = claims_clean_df.na.fill(
    {
        "claim_status": "Unknown",
        "priority": "Unknown",
    }
)

inspect_nulls(claims_clean_df)

print("\nClaims with unknown status:")

claims_clean_df.filter(F.col("claim_status") == "Unknown").show(10, truncate=False)

print("\nClaims with unknown priority:")

claims_clean_df.filter(F.col("priority") == "Unknown").show(10, truncate=False)

print("\n========== CUSTOMER NULL HANDLING ==========")

customers_clean_df = customers_df.na.drop(subset=["customer_id"])

customers_clean_df = customers_clean_df.na.fill(
    {
        "customer_name": "Unknown",
        "city": "Unknown",
    }
)

print(f"Original customers: {customers_count}")
print(f"Retained customers: {customers_clean_df.count()}")

inspect_nulls(customers_clean_df)

print("\nCustomers with incomplete information:")

customers_clean_df.filter(
    (F.col("customer_name") == "Unknown") | (F.col("city") == "Unknown")
).show(10, truncate=False)

print("\n========== FLAG MISSING CLAIM AMOUNTS ==========")

claims_clean_df = claims_clean_df.withColumn(
    "is_claim_amount_missing",
    F.col("claim_amount").isNull(),
)

claims_clean_df.select(
    "claim_id",
    "claim_amount",
    "is_claim_amount_missing",
).show(10, truncate=False)

missing_amount_claims_df = claims_clean_df.filter(F.col("claim_amount").isNull())

available_amount_claims_df = claims_clean_df.filter(F.col("claim_amount").isNotNull())

print(f"Claims with missing amount: {missing_amount_claims_df.count()}")

print(f"Claims with available amount: {available_amount_claims_df.count()}")

missing_amount_claims_df.show(10, truncate=False)

print("\n========== NULL HANDLING VALIDATION ==========")

assert (
    claims_clean_df.filter(
        F.col("claim_id").isNull() | F.col("customer_id").isNull()
    ).count()
    == 0
)

assert (
    claims_clean_df.filter(
        F.col("claim_status").isNull() | F.col("priority").isNull()
    ).count()
    == 0
)

assert (
    customers_clean_df.filter(
        F.col("customer_id").isNull()
        | F.col("customer_name").isNull()
        | F.col("city").isNull()
    ).count()
    == 0
)

assert (
    claims_clean_df.filter(F.col("is_claim_amount_missing")).count()
    == missing_amount_claims_df.count()
)

print("All null-handling validations passed!")

print("\n========== NULL HANDLING SUMMARY ==========")

print(f"Original claims: {claims_count}")
print(f"Retained claims: {claims_clean_df.count()}")
print(f"Rejected claims: {rejected_claims_count}")

print(f"Original customers: {customers_count}")
print(f"Retained customers: {customers_clean_df.count()}")

print("\nRemaining claim null counts:")

inspect_nulls(claims_clean_df)

print("\nRemaining customer null counts:")

inspect_nulls(customers_clean_df)


# Release cached datasets.
claims_df.unpersist()
customers_df.unpersist()

spark.stop()
