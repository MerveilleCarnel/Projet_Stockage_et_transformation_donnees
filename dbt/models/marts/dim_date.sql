-- models/marts/dim_date.sql
-- Table de dimension : dates des signalements

WITH dates AS (
    SELECT DISTINCT
        event_date,
        event_year,
        event_month
    FROM {{ ref('stg_adverse_events') }}
    WHERE event_date IS NOT NULL
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['event_date']) }} AS date_id,
    event_date,
    event_year::INT                             AS year,
    event_month::INT                            AS month,
    MONTHNAME(event_date)                       AS month_name,
    QUARTER(event_date)                         AS quarter,
    DAYOFWEEK(event_date)                       AS day_of_week,
    DAYNAME(event_date)                         AS day_name
FROM dates
