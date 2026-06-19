SELECT *
FROM bank_fraud
LIMIT 10;


--Q1. Calculate the following aggregate metrics:
--Total Transactions
--Total Customers
SELECT COUNT(*) AS total_transactions,
COUNT (DISTINCT(customer_id)) AS total_customers
FROM bank_fraud

--Total Fraud Transactions
SELECT COUNT(*) AS total_fraud_transactions
FROM bank_fraud
WHERE is_fraud =1;

--Fraud Percentage
SELECT (100* (SELECT COUNT(*)
    FROM bank_fraud
    WHERE is_fraud =1) / COUNT(*)) AS fraud_percentage
FROM bank_fraud

--Q2. Find the top 10 countries by transaction volume
SELECT country,
SUM(transaction_amount) AS transaction_volume
FROM bank_fraud
GROUP BY country
ORDER BY transaction_volume DESC
LIMIT 10


SELECT country,
COUNT(*) AS transaction_volume
FROM bank_fraud
GROUP BY country
ORDER BY transaction_volume DESC
LIMIT 10

--Q3. Find the top 10 cities generating the highest transaction value
SELECT city,
MAX(transaction_amount) AS highest_transaction_value
FROM bank_fraud
GROUP BY city
ORDER BY highest_transaction_value DESC
LIMIT 10

--Q4. Generate a complete data profiling report showing
--Q5. Determine the percentage distribution of transactions by:
--Payment Method
WITH payment_method_count AS (SELECT payment_method,
COUNT(*) AS count_total
FROM bank_fraud
GROUP BY payment_method)

SELECT payment_method,
count_total,
100*count_total /(SELECT SUM(count_total)
FROM payment_method_count) AS percentage
FROM payment_method_count

--Device Type
WITH device_type_count AS (SELECT device_type,
COUNT(*) AS count_total
FROM bank_fraud
GROUP BY device_type)

SELECT device_type,
count_total,
100*count_total / (SELECT SUM(count_total)
FROM device_type_count) AS percentage
FROM device_type_count

--Merchant Category
WITH merchant_category_count AS (SELECT merchant_category,
COUNT(*) AS count_total
FROM bank_fraud
GROUP BY device_type)

SELECT merchant_category,
count_total,
100*count_total / (SELECT SUM(count_total)
FROM merchant_category_count) AS percentage
FROM merchant_category_count

--Q6. Identify the top 20 customers by SUM(transaction_amount).
SELECT customer_id,
SUM(transaction_amount) AS total_transaction_amount
FROM bank_fraud
GROUP BY customer_id
ORDER BY total_transaction_amount DESC
LIMIT 20

--Q7. Calculate average transaction amount by age group
SELECT
CASE
    WHEN customer_age >65 THEN '65+'
    WHEN customer_age >=51 THEN '51-65'
    WHEN customer_age >=36 THEN '36-50'
    WHEN customer_age >=26 THEN '26-35'
    ELSE '18-25'
END AS age_group,
AVG(transaction_amount)
FROM bank_fraud
GROUP BY age_group
ORDER BY age_group

--Q8. Determine which age group has the highest fraud rate.
WITH age_fraud AS (SELECT
CASE
    WHEN customer_age >65 THEN '65+'
    WHEN customer_age >=51 THEN '51-65'
    WHEN customer_age >=36 THEN '36-50'
    WHEN customer_age >=26 THEN '26-35'
    ELSE '18-25'
END AS age_group,
COUNT(*) AS total_number_transactions,
SUM(is_fraud) AS total_fraud
FROM bank_fraud
GROUP BY age_group)

SELECT age_group,
100 * total_fraud/total_number_transactions AS fraud_rate
FROM age_fraud
ORDER BY fraud_rate DESC


--Q10. Calculate average account balance and credit score by country.
SELECT country,
AVG(account_balance),
AVG(credit_score)
FROM bank_fraud
GROUP BY country

--Q11. Calculate fraud rate by Merchant Category.
WITH merchant_fraud AS(
SELECT merchant_category,
COUNT(*) AS marchant_total_transactions,
SUM(is_fraud) AS merchant_total_fraud
FROM bank_fraud
GROUP BY merchant_category)

SELECT merchant_category,
100 * merchant_total_fraud / marchant_total_transactions AS fraud_rate
FROM merchant_fraud
ORDER BY fraud_rate DESC


--Q12. Determine fraud rate by Payment Method.
WITH payment_method_fraud AS(
SELECT payment_method,
COUNT(*) AS payment_method_total_transactions,
SUM(is_fraud) AS payment_method_total_fraud
FROM bank_fraud
GROUP BY payment_method)

SELECT payment_method,
100 * payment_method_total_fraud / payment_method_total_transactions AS fraud_rate
FROM payment_method_fraud
ORDER BY fraud_rate DESC


--Q13. Determine fraud rate by Device Type.
WITH device_type_fraud AS(
SELECT device_type,
COUNT(*) AS device_type_total_transactions,
SUM(is_fraud) AS device_type_total_fraud
FROM bank_fraud
GROUP BY device_type)

SELECT device_type,
100 * device_type_total_fraud / device_type_total_transactions AS fraud_rate
FROM device_type_fraud
ORDER BY fraud_rate DESC


--Q14. Find the most common fraud type. Output columns:
--•fraud_type
--•count
--•percentage
WITH fraud AS (
SELECT fraud_type,
COUNT(*) AS total_fraud
FROM bank_fraud
GROUP BY fraud_type)

SELECT fraud_type,
total_fraud,
100 * total_fraud / (SELECT SUM(total_fraud) FROM fraud) AS percentage
FROM fraud
WHERE fraud_type <> 'None'
ORDER BY percentage DESC

--Q15. Analyze fraud transactions occurring during:
--•Night vs. Day
WITH night_day_transactions AS (
SELECT is_night_transaction,
SUM(is_fraud) AS total_fraud,
COUNT(*) AS total_trasactions
FROM bank_fraud
GROUP BY is_night_transaction
)
SELECT is_night_transaction,
total_fraud,
100 * total_fraud / total_trasactions AS fraud_rate
FROM night_day_transactions

--•Weekend vs. Weekday
WITh weekend_transactions AS (
SELECT is_weekend,
SUM(is_fraud) AS total_fraud,
COUNT(*) AS total_trasactions
FROM bank_fraud
GROUP BY is_weekend
)
SELECT is_weekend,
total_fraud,
100 * total_fraud / total_trasactions AS fraud_rate
FROM weekend_transactions


--Q16. Find transactions where transaction_amount exceeds: AVG(transaction_amount) + 3 * STDDEV(transaction_amount)
--Identify and report potential anomalies.
SELECT transaction_id,
transaction_amount,
(SELECT AVG (transaction_amount) FROM bank_fraud) + 3 * (SELECT STDDEV(transaction_amount) FROM bank_fraud) AS condition
FROM bank_fraud
WHERE transaction_amount > condition

--Q17. Identify customers having more than 3 failed attempts AND Fraud = 1.
SELECT customer_id,
failed_attempts,
is_fraud
FROM bank_fraud
WHERE failed_attempts > 3 AND is_fraud = 1

--Q19. Analyze fraud rates for:
--•International Transactions
--•Domestic Transactions
WITh international_transactions AS (
SELECT is_international,
SUM(is_fraud) AS total_fraud,
COUNT(*) AS total_trasactions
FROM bank_fraud
GROUP BY is_international
)
SELECT is_international,
total_fraud,
100 * total_fraud / total_trasactions AS fraud_rate
FROM international_transactions

--Q20. Find customers who performed all of the following, then rank by risk:
--•International Transaction
--•Night Transaction
--•Failed Attempts > 2
WITH risk_ranking AS (
SELECT customer_id,
CASE
    WHEN fraud_type ='Account Takeover' THEN 6
    WHEN fraud_type ='Synthetic Identity' THEN 5
    WHEN fraud_type ='Identity Theft' THEN 4
    WHEN fraud_type ='Phishing' THEN 3
    WHEN fraud_type ='Card Cloning' THEN 2
    WHEN fraud_type ='Friendly Fraud' THEN 1
    ELSE 0
END AS risk_rank
FROM bank_fraud
WHERE is_international = 1 AND is_night_transaction = 1 AND failed_attempts > 2)

SELECT customer_id,
SUM(risk_rank) AS total_risk
FROM risk_ranking
GROUP BY customer_id
ORDER BY total_risk DESC

--Q21. Rank customers by transaction value within each country.
SELECT customer_id,
country,
transaction_amount,
RANK() OVER(PARTITION BY country
ORDER BY transaction_amount DESC) AS ranking
FROM bank_fraud

--Q22. Find the top 5 highest-value transactions in every merchant category.
WITH ranked_transactions AS (
SELECT
merchant_category,
transaction_amount,
ROW_NUMBER() OVER (PARTITION BY merchant_category
ORDER BY transaction_amount DESC) AS ranking
FROM bank_fraud)

SELECT merchant_category,
transaction_amount,
ranking
FROM ranked_transactions
WHERE ranking <=5

--Q23. Calculate cumulative transaction amount per customer over time.
SELECT
customer_id,
transaction_date,
transaction_amount,
SUM(transaction_amount) OVER (PARTITION BY customer_id
ORDER BY transaction_date) AS cumulative_transaction_amount
FROM bank_fraud
ORDER BY customer_id, transaction_date


--Q26. Create a View: VW_HIGH_RISK_TRANSACTIONS
--Include records where:
--•Transaction is International
--•Transaction occurred at Night
--•Failed Attempts > 2
CREATE VIEW VW_HIGH_RISK_TRANSACTIONS AS
SELECT *
FROM bank_fraud
WHERE is_international = 1 AND is_night_transaction = 1 AND failed_attempts > 2


--Q27. Create a Materialized View for daily fraud reporting.
CREATE MATERIALIZED VIEW DAILY_FRAUD_REPORT AS
SELECT transaction_date,
COUNT(*) AS fraud_count,
SUM(transaction_amount) AS total_fraud_amount
FROM TRANSACTIONS
WHERE is_fraud = 1
GROUP BY transaction_date


--Q28. Detect "Suspicious Customers" using only SQL. Criteria:
--•Above-average transaction amount
--•International transaction
--•More than 2 failed attempts
--•Credit score below 600
SELECT customer_id,
credit_score,
transaction_amount,
failed_attempts,
is_international
FROM bank_fraud
WHERE credit_score < 600 AND is_international = 1 AND failed_attempts > 2 AND transaction_amount > (SELECT AVG(transaction_amount) FROM bank_fraud)
