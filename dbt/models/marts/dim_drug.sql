-- models/marts/dim_drug.sql
-- Table de dimension : médicaments

WITH drugs AS (
    SELECT DISTINCT
        drug_name,
        drug_indication,
        CAST(drug_route AS VARCHAR) AS drug_route
    FROM {{ ref('stg_adverse_events') }}
    WHERE drug_name IS NOT NULL
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['drug_name']) }} AS drug_id,
    drug_name,
    COALESCE(drug_indication, 'Unknown')    AS drug_indication,
    COALESCE(drug_route, 'Unknown')         AS drug_route
FROM drugs
