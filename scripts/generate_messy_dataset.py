import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

DATA_DIR = Path("data")


def read_csv(file_path):
    with file_path.open("r", encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def write_csv(file_path, records):
    with file_path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys()),
        )
        writer.writeheader()
        writer.writerows(records)


def introduce_nulls(records, column, count):
    for record in random.sample(records, count):
        record[column] = ""


def introduce_inconsistent_text(records, column, count):
    for record in random.sample(records, count):
        value = record[column]

        if value:
            record[column] = random.choice(
                [
                    f"  {value.lower()}  ",
                    value.upper(),
                    value.lower(),
                ]
            )


def add_claim_dates(claims):
    start_date = date(2025, 1, 1)

    date_formats = [
        "%Y-%m-%d",
        "%d/%m/%Y",
        "%d-%m-%Y",
    ]

    for claim in claims:
        claim_date = start_date + timedelta(days=random.randint(0, 364))

        claim["claim_date"] = claim_date.strftime(random.choice(date_formats))


def generate_messy_claims():
    claims = read_csv(DATA_DIR / "claims_2000.csv")

    original_count = len(claims)

    # Add dates for future window function operations.
    add_claim_dates(claims)

    # Introduce invalid negative claim amounts.
    for claim in random.sample(claims, 15):
        claim["claim_amount"] = str(-abs(int(claim["claim_amount"])))

    # Introduce missing values.
    introduce_nulls(claims, "claim_id", 10)
    introduce_nulls(claims, "customer_id", 15)
    introduce_nulls(claims, "claim_amount", 20)
    introduce_nulls(claims, "claim_status", 20)
    introduce_nulls(claims, "priority", 25)

    # Introduce inconsistent text formatting.
    introduce_inconsistent_text(claims, "claim_type", 40)

    # Generate exact duplicate rows.
    exact_duplicates = [claim.copy() for claim in random.sample(claims, 30)]

    # Generate duplicates on the claim_id business key.
    business_duplicates = []

    valid_claims = [claim for claim in claims if claim["claim_id"]]

    for claim in random.sample(valid_claims, 20):
        duplicate = claim.copy()

        duplicate["claim_status"] = (
            "Under Review" if claim["claim_status"] != "Under Review" else "Submitted"
        )

        business_duplicates.append(duplicate)

    claims.extend(exact_duplicates)
    claims.extend(business_duplicates)

    random.shuffle(claims)

    output_path = DATA_DIR / "claims_messy.csv"
    write_csv(output_path, claims)

    print("\n========== MESSY CLAIMS DATASET ==========")
    print(f"Original records: {original_count}")
    print(f"Exact duplicates added: {len(exact_duplicates)}")
    print(f"Business duplicates added: {len(business_duplicates)}")
    print(f"Final records: {len(claims)}")
    print(f"Output file: {output_path}")


def generate_messy_customers():
    customers = read_csv(DATA_DIR / "customers_1000.csv")

    original_count = len(customers)

    # Introduce missing customer information.
    introduce_nulls(customers, "customer_name", 15)
    introduce_nulls(customers, "city", 20)

    # Introduce inconsistent city formatting.
    introduce_inconsistent_text(customers, "city", 30)

    # Generate exact duplicate rows.
    exact_duplicates = [customer.copy() for customer in random.sample(customers, 20)]

    # Generate duplicates on the customer_id business key.
    business_duplicates = []

    for customer in random.sample(customers, 30):
        duplicate = customer.copy()
        duplicate["city"] = "Unknown"

        business_duplicates.append(duplicate)

    customers.extend(exact_duplicates)
    customers.extend(business_duplicates)

    random.shuffle(customers)

    output_path = DATA_DIR / "customers_messy.csv"
    write_csv(output_path, customers)

    print("\n========== MESSY CUSTOMERS DATASET ==========")
    print(f"Original records: {original_count}")
    print(f"Exact duplicates added: {len(exact_duplicates)}")
    print(f"Business duplicates added: {len(business_duplicates)}")
    print(f"Final records: {len(customers)}")
    print(f"Output file: {output_path}")


if __name__ == "__main__":
    generate_messy_claims()
    generate_messy_customers()

    print("\nMessy datasets generated successfully!")
