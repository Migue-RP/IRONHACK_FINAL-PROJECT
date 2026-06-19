SELECT
    customer_id,
    gender,
    senior_citizen,
    tenure_group

FROM {{ ref('int_customer_features') }}