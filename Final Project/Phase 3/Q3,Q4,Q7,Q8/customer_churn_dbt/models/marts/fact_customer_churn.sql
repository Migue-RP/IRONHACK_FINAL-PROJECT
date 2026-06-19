{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='customer_id'
) }}

SELECT

    customer_id,
    tenure,
    monthly_charges,
    total_charges,
    contract,
    internetservice,
    tenure_group,
    churn_flag,

    CURRENT_TIMESTAMP() AS loaded_at

FROM {{ ref('int_customer_features') }}