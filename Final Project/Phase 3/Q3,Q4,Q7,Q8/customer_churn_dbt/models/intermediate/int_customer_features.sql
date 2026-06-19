SELECT
    customer_id,
    gender,
    senior_citizen,
    tenure,
    monthly_charges,
    total_charges,
    contract,
    internetservice,
    CASE
        WHEN tenure < 12 THEN 'New'
        WHEN tenure < 48 THEN 'Established'
        ELSE 'Loyal'
    END AS tenure_group,
    CASE
        WHEN churn = 'Yes' THEN 1
        ELSE 0
    END AS churn_flag

FROM {{ ref('stg_customers') }}