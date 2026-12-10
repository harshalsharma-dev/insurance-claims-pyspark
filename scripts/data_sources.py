import time
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def get_directory_size(path):
    path = Path(path)

    if path.is_file():
        return path.stat().st_size

    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def format_size(size_bytes):
    return f"{size_bytes / 1024:.2f} KB"


spark = (
    SparkSession.builder.appName("InsuranceClaimsDataSources")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read CSV datasets with explicit options.
claims_csv = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "FAILFAST")
    .load("data/claims_2000.csv")
)

customers_csv = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "FAILFAST")
    .load("data/customers_1000.csv")
)

# Read JSON Lines datasets.
claims_json = (
    spark.read.format("json").option("mode", "FAILFAST").load("data/claims_2000.json")
)

customers_json = (
    spark.read.format("json")
    .option("mode", "FAILFAST")
    .load("data/customers_1000.json")
)

# Display record counts.
print("\n========== DATA SOURCE COUNTS ==========")
print("Claims CSV:", claims_csv.count())
print("Claims JSON:", claims_json.count())
print("Customers CSV:", customers_csv.count())
print("Customers JSON:", customers_json.count())

# Inspect schemas.
print("\n========== CSV CLAIMS SCHEMA ==========")
claims_csv.printSchema()

print("\n========== JSON CLAIMS SCHEMA ==========")
claims_json.printSchema()

# Preview records.
print("\n========== JSON CLAIMS SAMPLE ==========")
claims_json.show(5, truncate=False)

# Write datasets in Parquet format.
claims_parquet_path = "data/processed/claims_parquet"
customers_parquet_path = "data/processed/customers_parquet"

claims_csv.write.mode("overwrite").parquet(claims_parquet_path)
customers_csv.write.mode("overwrite").parquet(customers_parquet_path)

# Read Parquet datasets.
claims_parquet = spark.read.parquet(claims_parquet_path)
customers_parquet = spark.read.parquet(customers_parquet_path)

print("\n========== PARQUET DATASET COUNTS ==========")
print("Claims Parquet:", claims_parquet.count())
print("Customers Parquet:", customers_parquet.count())

print("\n========== PARQUET CLAIMS SCHEMA ==========")
claims_parquet.printSchema()

print("\n========== PARQUET CLAIMS SAMPLE ==========")
claims_parquet.show(5, truncate=False)

# Compare storage sizes for claims datasets.
print("\n========== CLAIMS FILE SIZE COMPARISON ==========")

file_sizes = {
    "CSV": get_directory_size("data/claims_2000.csv"),
    "JSON": get_directory_size("data/claims_2000.json"),
    "Parquet": get_directory_size(claims_parquet_path),
}

for file_format, size in file_sizes.items():
    print(f"{file_format}: {format_size(size)}")

    # Benchmark CSV vs Parquet.
print("\n========== CSV VS PARQUET PERFORMANCE ==========")

print("\nCSV query:")
start_time = time.perf_counter()

csv_result = (
    claims_csv.select("claim_type", "claim_amount")
    .groupBy("claim_type")
    .sum("claim_amount")
)

csv_result.show()

csv_time = time.perf_counter() - start_time

print("\nParquet query:")
start_time = time.perf_counter()

parquet_result = (
    claims_parquet.select("claim_type", "claim_amount")
    .groupBy("claim_type")
    .sum("claim_amount")
)

parquet_result.show()

parquet_time = time.perf_counter() - start_time

print(f"CSV execution time: {csv_time:.4f} seconds")
print(f"Parquet execution time: {parquet_time:.4f} seconds")

# Inspect physical execution plans.
print("\n========== CSV EXECUTION PLAN ==========")
csv_result.explain(mode="formatted")

print("\n========== PARQUET EXECUTION PLAN ==========")
parquet_result.explain(mode="formatted")

# Analyze distinct counts for partitioning.
print("\n========== PARTITION COLUMN ANALYSIS ==========")

categorical_columns = ["claim_type", "claim_status", "priority"]

for column in categorical_columns:
    distinct_count = claims_csv.select(column).distinct().count()
    print(f"{column}: {distinct_count} distinct values")

# Write partitioned Parquet dataset.
partitioned_path = "data/processed/claims_partitioned"

claims_csv.write.mode("overwrite").partitionBy("claim_type").parquet(partitioned_path)

# Read partitioned dataset.
partitioned_claims = spark.read.parquet(partitioned_path)

print("\n========== PARTITIONED PARQUET ==========")
print("Total records:", partitioned_claims.count())

partitioned_claims.groupBy("claim_type").count().show()

# Verify partition pruning.
print("\n========== PARTITION PRUNING ==========")

motor_claims = partitioned_claims.filter(partitioned_claims.claim_type == "Motor")

print("Motor claims:", motor_claims.count())

print("\n========== PARTITION PRUNING EXECUTION PLAN ==========")
motor_claims.explain(mode="formatted")

# Demonstrate CSV reading options and malformed record handling.
print("\n========== CSV READING OPTIONS ==========")

malformed_csv_path = Path("data/processed/sample_malformed.csv")
malformed_csv_path.parent.mkdir(parents=True, exist_ok=True)

malformed_csv_path.write_text(
    "claim_id,claim_amount\nCLM001,10000\nCLM002,invalid_amount\nCLM003,30000\n",
    encoding="utf-8",
)

malformed_schema = StructType(
    [
        StructField("claim_id", StringType(), True),
        StructField("claim_amount", IntegerType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

# PERMISSIVE: retain malformed records and capture them.
permissive_df = (
    spark.read.format("csv")
    .schema(malformed_schema)
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .load(str(malformed_csv_path))
)

print("\nPERMISSIVE mode:")
permissive_df.show(truncate=False)

# DROPMALFORMED: skip malformed records.
drop_df = (
    spark.read.format("csv")
    .schema(malformed_schema)
    .option("header", "true")
    .option("mode", "DROPMALFORMED")
    .load(str(malformed_csv_path))
)

print("\nDROPMALFORMED mode:")
drop_df.show(truncate=False)

# FAILFAST: raise an exception on malformed records.
print("\nFAILFAST mode:")

try:
    failfast_df = (
        spark.read.format("csv")
        .schema(malformed_schema)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .load(str(malformed_csv_path))
    )

    failfast_df.show(truncate=False)

except Py4JJavaError as error:
    print("FAILFAST detected malformed data.")
    print("Exception type:", type(error).__name__)


# Read a multi-line JSON document.
multiline_json_path = Path("data/processed/sample_multiline.json")
multiline_json_path.parent.mkdir(parents=True, exist_ok=True)

multiline_json_path.write_text(
    """{
        "claim_id": "CLM1001",
        "customer_id": "CUST0001",
        "claim_type": "Motor",
        "claim_amount": 45000,
        "claim_status": "Approved",
        "priority": "High"
    }""",
    encoding="utf-8",
)

multiline_df = (
    spark.read.format("json")
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .load(str(multiline_json_path))
)

print("\n========== MULTILINE JSON READING ==========")
multiline_df.show(truncate=False)
multiline_df.printSchema()


# Demonstrate Parquet writing modes.
print("\n========== PARQUET WRITING MODES ==========")

write_mode_df = spark.createDataFrame(
    [
        ("CLM9001", "Motor", 10000),
        ("CLM9002", "Health", 20000),
    ],
    ["claim_id", "claim_type", "claim_amount"],
)

base_path = "data/processed/write_modes"

# OVERWRITE: replaces existing data.
overwrite_path = f"{base_path}/overwrite"
write_mode_df.write.mode("overwrite").parquet(overwrite_path)
write_mode_df.write.mode("overwrite").parquet(overwrite_path)

print(
    "Overwrite record count:",
    spark.read.parquet(overwrite_path).count(),
)

# APPEND: adds records to existing data.
append_path = f"{base_path}/append"
write_mode_df.write.mode("overwrite").parquet(append_path)
write_mode_df.write.mode("append").parquet(append_path)

print(
    "Append record count:",
    spark.read.parquet(append_path).count(),
)

# ERROR: raises an exception if the destination already exists.
error_path = f"{base_path}/error"
write_mode_df.write.mode("overwrite").parquet(error_path)

try:
    write_mode_df.write.mode("error").parquet(error_path)
except AnalysisException as error:
    print("Error mode:", type(error).__name__)

# IGNORE: leaves existing data unchanged.
ignore_path = f"{base_path}/ignore"
write_mode_df.write.mode("overwrite").parquet(ignore_path)

different_df = spark.createDataFrame(
    [("CLM9999", "Property", 50000)],
    ["claim_id", "claim_type", "claim_amount"],
)

different_df.write.mode("ignore").parquet(ignore_path)

print("Ignore mode existing data:")
spark.read.parquet(ignore_path).show()

spark.stop()
