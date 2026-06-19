SELECT DISTINCT
    contract,
    paymentmethod,
    internetservice

FROM {{ ref('stg_customers') }}