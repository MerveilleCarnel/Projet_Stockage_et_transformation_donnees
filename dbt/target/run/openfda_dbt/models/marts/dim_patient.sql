
  
    

        create or replace transient table OPENFDA_DW.ANALYTICS_ANALYTICS.dim_patient
         as
        (-- models/marts/dim_patient.sql
-- Table de dimension : profils patients

WITH patients AS (
    SELECT DISTINCT
        patient_sex,
        age_group
    FROM OPENFDA_DW.ANALYTICS_RAW.stg_adverse_events
)

SELECT
    md5(cast(coalesce(cast(patient_sex as TEXT), '_dbt_utils_surrogate_key_null_') || '-' || coalesce(cast(age_group as TEXT), '_dbt_utils_surrogate_key_null_') as TEXT)) AS patient_profile_id,
    COALESCE(patient_sex, 'Unknown')    AS patient_sex,
    COALESCE(age_group,   'Unknown')    AS age_group
FROM patients
        );
      
  