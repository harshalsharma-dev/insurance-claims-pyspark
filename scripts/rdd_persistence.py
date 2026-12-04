from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import SparkSession

# ---------------------------------------------------------
# 1. Create Spark Session
# ---------------------------------------------------------

spark = (
    SparkSession.builder.appName("InsuranceClaimsPersistence")
    .master("local[*]")
    .getOrCreate()
)


sc = spark.sparkContext
sc.setLogLevel("WARN")


# ---------------------------------------------------------
# 2. Read and Prepare Claims Data
# ---------------------------------------------------------

claims_rdd = sc.textFile("data/sample_claims.csv")

# Remove empty lines and the CSV header.
cleaned_rdd = claims_rdd.map(lambda line: line.strip())
non_empty_rdd = cleaned_rdd.filter(lambda line: line != "")

header = non_empty_rdd.first()

claims_data_rdd = non_empty_rdd.filter(lambda line: line != header)


# ---------------------------------------------------------
# 3. Parse and Validate Claims
# ---------------------------------------------------------


def is_valid_claim(row):
    if len(row) != 6:
        return False

    try:
        return float(row[3]) > 0
    except ValueError:
        return False


parsed_claims_rdd = claims_data_rdd.map(lambda line: line.split(","))

valid_claims_rdd = parsed_claims_rdd.filter(is_valid_claim)


# ---------------------------------------------------------
# 4. Cache the Valid Claims RDD
# ---------------------------------------------------------

# valid_claims_rdd.cache()

# # First action: computes the RDD and populates the cache.
# start_time = perf_counter()

# total_claims = valid_claims_rdd.count()

# first_execution_time = perf_counter() - start_time

# print("\n========== RDD CACHING ==========")
# print("Total Valid Claims:", total_claims)
# print(f"First Execution Time: {first_execution_time:.6f} seconds")


# ---------------------------------------------------------
# 4.1 Demonstrate RDD Persistence
# ---------------------------------------------------------

# Persist the valid claims RDD in memory and disk.
valid_claims_rdd.persist(StorageLevel.MEMORY_AND_DISK)

# First action computes and stores the RDD.
total_claims = valid_claims_rdd.count()

print("\n========== RDD PERSISTENCE ==========")
print("Storage Level:", valid_claims_rdd.getStorageLevel())
print("Total Valid Claims:", total_claims)

# Reuse persisted data.
motor_claims = valid_claims_rdd.filter(lambda row: row[2] == "Motor").count()

health_claims = valid_claims_rdd.filter(lambda row: row[2] == "Health").count()

print("Motor Claims:", motor_claims)
print("Health Claims:", health_claims)

# Release persisted data.
valid_claims_rdd.unpersist()
print("Persisted RDD Released Successfully")


# ---------------------------------------------------------
# 5. Reuse the Cached RDD
# ---------------------------------------------------------

start_time = perf_counter()

motor_claims = valid_claims_rdd.filter(lambda row: row[2] == "Motor").count()

second_execution_time = perf_counter() - start_time

print("Motor Claims:", motor_claims)
print(f"Second Execution Time: {second_execution_time:.6f} seconds")


# ---------------------------------------------------------
# 6. Release Cached Data
# ---------------------------------------------------------

valid_claims_rdd.unpersist()


# ---------------------------------------------------------
# 5. Demonstrate RDD Partitioning
# ---------------------------------------------------------

print("\n========== RDD PARTITIONING ==========")

# Create an RDD with 2 partitions.
partition_rdd = sc.parallelize(range(1, 101), 2)

print("Original Partitions:", partition_rdd.getNumPartitions())


# ---------------------------------------------------------
# 6. Repartition - Increase Partitions
# ---------------------------------------------------------

repartitioned_rdd = partition_rdd.repartition(6)

print("After Repartition:", repartitioned_rdd.getNumPartitions())


# ---------------------------------------------------------
# 7. Coalesce - Decrease Partitions
# ---------------------------------------------------------

coalesced_rdd = repartitioned_rdd.coalesce(2)

print("After Coalesce:", coalesced_rdd.getNumPartitions())


# ---------------------------------------------------------
# 8. Verify Records
# ---------------------------------------------------------

print("Total Records:", coalesced_rdd.count())

print("Sample Records:", coalesced_rdd.take(10))


# ---------------------------------------------------------
# 9. Demonstrate Broadcast Variables
# ---------------------------------------------------------

print("\n========== BROADCAST VARIABLES ==========")

# Small lookup dictionary maintained by the driver.
claim_risk_lookup = {
    "Motor": "High Risk",
    "Health": "Medium Risk",
    "Property": "Low Risk",
}

# Broadcast the dictionary to worker nodes.
broadcast_claim_risk = sc.broadcast(claim_risk_lookup)


# Read and parse valid claims.
# Reuse valid_claims_rdd from the earlier implementation.

# Enrich each claim with its risk category.
enriched_claims_rdd = valid_claims_rdd.map(
    lambda row: (
        row[0],  # Claim ID
        row[2],  # Claim Type
        broadcast_claim_risk.value.get(row[2], "Unknown Risk"),
    )
)

# Display enriched claims.
for claim in enriched_claims_rdd.collect():
    print(claim)


# Release the broadcast variable.
broadcast_claim_risk.unpersist()


# ---------------------------------------------------------
# 10. Demonstrate Accumulators
# ---------------------------------------------------------

print("\n========== ACCUMULATORS ==========")

# Create an accumulator to count invalid claims.
invalid_claim_counter = sc.accumulator(0)


# Function to validate claims and update the counter.
def validate_claim_with_accumulator(row):

    try:
        is_valid = len(row) == 6 and float(row[3]) > 0
    except (ValueError, TypeError):
        is_valid = False

    if not is_valid:
        invalid_claim_counter.add(1)

    return is_valid


# Read raw claim records.
raw_claims_rdd = non_empty_rdd.filter(lambda line: line != header)

parsed_rdd = raw_claims_rdd.map(lambda line: line.split(","))

# Execute validation using an action.
valid_rdd = parsed_rdd.filter(validate_claim_with_accumulator)

valid_count = valid_rdd.count()

print("Valid Claims:", valid_count)
print("Invalid Claims:", invalid_claim_counter.value)


spark.stop()
