SELECT
    customer_id,
    phoneservice,
    multiplelines,
    onlinesecurity,
    onlinebackup,
    deviceprotection,
    techsupport,
    streamingtv,
    streamingmovies

FROM {{ ref('stg_customers') }}