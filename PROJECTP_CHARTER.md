Insurance Claims Analytics
PROJECT CHARTER · PYSPARK

1. Assigned domain

Insurance Claims Management — Motor, Health and Property insurance.

2. Business questions
Business question	Who needs the answer?
How many claims are received monthly?	Management
Which insurance category has the most claims?	Business Analysts
What is the total approved claim amount?	Finance Team
Which claims are rejected and why?	Claims Managers
How many claims have high priority?	Operations Team
What is the average claim processing time?	Management

3. Initial dataset design
Dataset	Estimated real-world size
Claims (main fact dataset)	500,000–5 million rows
Customers	100,000–500,000 rows
Policies	100,000–1 million rows
Claim payments	200,000–3 million rows

These are our initial planning estimates, not measured business volumes.

4. Main claims dataset columns
- claim_id
- customer_id
- policy_number
- claim_type (Motor, Health, Property)
- claim_amount
- claim_status
- priority
- claim_date
- approval_date
- settlement_date
- incident_location
- description

5. Expected data quality problems
- Missing customer IDs.
- Duplicate claim records.
- Inconsistent claim status values.
- Invalid dates.
- Missing claim amounts.
- Inconsistent insurance category names.
- Extremely high claim amounts (potential outliers).