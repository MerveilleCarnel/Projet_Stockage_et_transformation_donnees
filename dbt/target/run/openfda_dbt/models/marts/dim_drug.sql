
  
    

        create or replace transient table OPENFDA_DW.ANALYTICS_ANALYTICS.dim_drug
         as
        (-- models/marts/dim_drug.sql
-- Table de dimension : médicaments

WITH drugs AS (
    SELECT DISTINCT
        drug_name,
        drug_indication,
        CAST(drug_route AS VARCHAR) AS drug_route
    FROM OPENFDA_DW.ANALYTICS_RAW.stg_adverse_events
    WHERE drug_name IS NOT NULL
)

SELECT
    md5(cast(coalesce(cast(drug_name as TEXT), '_dbt_utils_surrogate_key_null_') as TEXT)) AS drug_id,
    drug_name,
    COALESCE(drug_indication, 'Unknown')    AS drug_indication,
    COALESCE(drug_route, 'Unknown')         AS drug_route
FROM drugs
        );
      
  