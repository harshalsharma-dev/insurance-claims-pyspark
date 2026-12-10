import csv
import json
import random
from pathlib import Path

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

# Project paths
DATA_DIR = Path("data")
CLAIMS_FILE = DATA_DIR / "claims_2000.csv"
CUSTOMERS_FILE = DATA_DIR / "customers_1000.csv"

CLAIMS_JSON_FILE = DATA_DIR / "claims_2000.json"
CUSTOMERS_JSON_FILE = DATA_DIR / "customers_1000.json"

# Dataset sizes
TOTAL_CUSTOMERS = 1000
TOTAL_CLAIMS = 2000

CLAIM_TYPES = ["Motor", "Health", "Property"]
CLAIM_STATUSES = ["Submitted", "Under Review", "Approved", "Rejected", "Settled"]
PRIORITIES = ["Low", "Medium", "High"]


def generate_customers():
    customers = []

    for number in range(1, TOTAL_CUSTOMERS + 1):
        customers.append(
            {
                "customer_id": f"CUST{number:04d}",
                "customer_name": fake.name(),
                "city": fake.city(),
            }
        )

    return customers


def generate_claims():
    claims = []

    for number in range(1, TOTAL_CLAIMS + 1):
        # Some claims intentionally reference missing customers.
        customer_number = (
            random.randint(1001, 1010)
            if number % 50 == 0
            else random.randint(1, TOTAL_CUSTOMERS)
        )

        claims.append(
            {
                "claim_id": f"CLM{number:05d}",
                "customer_id": f"CUST{customer_number:04d}",
                "claim_type": random.choice(CLAIM_TYPES),
                "claim_amount": random.randint(5000, 500000),
                "claim_status": random.choice(CLAIM_STATUSES),
                "priority": random.choice(PRIORITIES),
            }
        )

    return claims


def save_csv(file_path, records):
    with file_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)


def save_json(file_path, records):
    with file_path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    customers = generate_customers()
    claims = generate_claims()

    save_json(CUSTOMERS_JSON_FILE, customers)
    save_json(CLAIMS_JSON_FILE, claims)

    save_csv(CUSTOMERS_FILE, customers)
    save_csv(CLAIMS_FILE, claims)

    print("Synthetic datasets generated successfully!")
    print(f"Customers generated: {len(customers)}")
    print(f"Claims generated: {len(claims)}")
    print(f"Customer file: {CUSTOMERS_FILE}")
    print(f"Claims file: {CLAIMS_FILE}")
    print(f"Customer JSON file: {CUSTOMERS_JSON_FILE}")
    print(f"Claims JSON file: {CLAIMS_JSON_FILE}")


if __name__ == "__main__":
    main()
