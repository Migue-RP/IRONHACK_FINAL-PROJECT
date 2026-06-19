with source_data as (

    SELECT *
    FROM {{ source('raw', 'customer_churn_raw') }}

)

SELECT

    customerid AS customer_id,
    gender,
    seniorcitizen AS senior_citizen,
    partner,
    dependents,
    tenure,

    phoneservice,
    multiplelines,
    internetservice,

    onlinesecurity,
    onlinebackup,
    deviceprotection,
    techsupport,
    streamingtv,
    streamingmovies,

    contract,
    paperlessbilling,
    paymentmethod,

    CAST(monthlycharges AS FLOAT) AS monthly_charges,
    CAST(totalcharges AS FLOAT) AS total_charges,

    churn

FROM source_data