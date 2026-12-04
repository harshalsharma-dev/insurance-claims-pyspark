from pyspark.sql import SparkSession

# =====================================================
# 1. CREATE SPARK SESSION AND SPARK CONTEXT
# =====================================================

spark = (
    SparkSession.builder.appName("InsuranceClaimsAnalytics")
    .master("local[*]")
    .getOrCreate()
)

# Reduce unnecessary Spark log messages
spark.sparkContext.setLogLevel("WARN")

# SparkContext is used for creating and working with RDDs
sc = spark.sparkContext


# =====================================================
# 2. CREATE RDD USING parallelize()
# =====================================================

# Create a normal Python list of claim IDs
claim_ids = [101, 102, 103, 104, 105]

# Convert the Python list into a distributed RDD
claims_rdd = sc.parallelize(claim_ids)

# collect(): Retrieve all elements from the RDD
# count(): Count the total number of elements
# getNumPartitions(): Check how many partitions Spark created

print("\n========== RDD CREATION ==========")
print("RDD Data:", claims_rdd.collect())
print("Number of Elements:", claims_rdd.count())
print("Number of Partitions:", claims_rdd.getNumPartitions())


# =====================================================
# 3. RDD TRANSFORMATIONS: map(), filter()
# =====================================================

# map(): Transform each claim ID into a formatted claim ID
formatted_rdd = claims_rdd.map(lambda claim_id: f"CLM-{claim_id}")

print("\nFormatted Claims:", formatted_rdd.collect())


# filter(): Keep only even claim IDs
even_claims_rdd = claims_rdd.filter(lambda claim_id: claim_id % 2 == 0)

print("Even Claim IDs:", even_claims_rdd.collect())


# Chain transformations:
# First multiply each ID by 10, then keep values greater than 1020
processed_rdd = claims_rdd.map(lambda claim_id: claim_id * 10).filter(
    lambda claim_id: claim_id > 1020
)

print("Processed Claims:", processed_rdd.collect())


# =====================================================
# 4. RDD TRANSFORMATION: flatMap()
# =====================================================

# Sample insurance claim descriptions
claim_descriptions = [
    "Vehicle accident damage",
    "Health insurance hospital bill",
    "Property fire damage",
]

# Create an RDD from the descriptions
descriptions_rdd = sc.parallelize(claim_descriptions)

# flatMap(): Split each description into individual words
# and flatten all resulting word lists into one RDD
words_rdd = descriptions_rdd.flatMap(lambda description: description.split())

print("\n========== FLATMAP EXAMPLE ==========")
print("Individual Words:", words_rdd.collect())
print("Total Words:", words_rdd.count())


# =====================================================
# 5. RDD ACTIONS
# =====================================================

print("\n========== RDD ACTIONS ==========")

# take(3): Retrieve only the first three elements
print("First 3 Claims:", claims_rdd.take(3))

# first(): Retrieve the first element
print("First Claim:", claims_rdd.first())

# reduce(): Combine all elements into a single value
# Here, calculate the sum of all claim IDs
total_claim_ids = claims_rdd.reduce(lambda a, b: a + b)

print("Sum of Claim IDs:", total_claim_ids)


# =====================================================
# 6. READ INSURANCE CLAIMS CSV USING textFile()
# =====================================================

# textFile(): Read the CSV as an RDD of text lines
claims_file_rdd = sc.textFile("data/sample_claims.csv")

print("\n========== CSV FILE READING ==========")

# take(5): Display only the first five lines
print("First 5 CSV Lines:")

for line in claims_file_rdd.take(5):
    print(line)

# Count all lines, including the CSV header
print("Total CSV Lines:", claims_file_rdd.count())

# Check the number of file partitions
print("File RDD Partitions:", claims_file_rdd.getNumPartitions())


# =====================================================
# 7. REMOVE CSV HEADER
# =====================================================

# textFile() reads the header as an ordinary text line.
# first() retrieves that header.
header = claims_file_rdd.first()


# Remove the header so it is not treated as a claim record.
claims_data_rdd = claims_file_rdd.filter(lambda line: line != header)

print("\n========== HEADER REMOVAL ==========")
print("CSV Header:", header)
print("Actual Data Records:", claims_data_rdd.count())


# =====================================================
# 8. PARSE AND VALIDATE CLAIM RECORDS
# =====================================================

# map(): Split each CSV line into individual columns.
parsed_claims_rdd = claims_data_rdd.map(lambda line: line.split(","))
print(parsed_claims_rdd.collect(), "152")


# Define a function to validate each claim record.
def is_valid_claim(row):
    # A valid record must contain exactly six columns.
    if len(row) != 6:
        return False

    # Claim amount must be convertible to a number.
    try:
        amount = float(row[3])
    except ValueError:
        return False

    # Claim amount must be positive.
    if amount <= 0:
        return False

    return True


# filter(): Keep only records that pass validation.
valid_claims_rdd = parsed_claims_rdd.filter(is_valid_claim)

# Identify records that failed validation.
invalid_claims_rdd = parsed_claims_rdd.filter(lambda row: not is_valid_claim(row))

print("\n========== CLAIM VALIDATION ==========")
print("Parsed Records:", parsed_claims_rdd.count())
print("Valid Claim Records:", valid_claims_rdd.count())
print("Invalid Claim Records:", invalid_claims_rdd.count())

# Display invalid records for investigation.
print("\nInvalid Record Details:")

for row in invalid_claims_rdd.take(10):
    print(row)


# ---------------------------------------------------------
# 9. Demonstrate Safe RDD Actions
# ---------------------------------------------------------

# Create a large RDD with 1 million records.
large_rdd = sc.range(0, 1_000_000, numSlices=8)

# Count records without transferring all records to the driver.
print("\nLarge RDD Record Count:", large_rdd.count())

# Retrieve only the first 10 records.
# take() is safer than collect() when inspecting large datasets.
print("First 10 Records:", large_rdd.take(10))

# Avoid calling collect() on this large RDD.
# collect() would transfer all 1 million records to driver memory.


# =====================================================
# 10. INSURANCE CLAIMS ANALYTICS USING RDDs
# =====================================================

# Business question:
# How many claims belong to each claim type and status?


# flatMap(): Generate two key-value pairs for every claim:
# 1. Claim type with count 1
# 2. Claim status with count 1

claim_categories_rdd = valid_claims_rdd.flatMap(
    lambda row: [(f"claim_type:{row[2]}", 1), (f"claim_status:{row[4]}", 1)]
)


# reduceByKey(): Group identical keys and add their counts.
category_counts_rdd = claim_categories_rdd.reduceByKey(lambda a, b: a + b)


# Display aggregated results.
# collect() is acceptable here because the output contains
# only a small number of aggregated categories.

print("\n========== INSURANCE CLAIMS ANALYTICS ==========")

for category, count in sorted(category_counts_rdd.collect()):
    print(f"{category}: {count}")


# =====================================================
# 10. RDD LINEAGE
# =====================================================

# toDebugString(): Display the RDD dependency information.
# It helps us understand the sequence of transformations
# and operations used to generate the final RDD.

print("\n========== RDD LINEAGE ==========")

print(category_counts_rdd.toDebugString().decode("utf-8"))


# =====================================================
# 11. STOP SPARK SESSION
# =====================================================

# Release Spark resources after completing the operations.
spark.stop()
