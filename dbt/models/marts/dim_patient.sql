-- models/marts/dim_patient.sql
-- Table de dimension : profils patients

WITH patients AS (
    SELECT DISTINCT
        patient_sex,
        age_group
    FROM {{ ref('stg_adverse_events') }}
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['patient_sex', 'age_group']) }} AS patient_profile_id,
    COALESCE(patient_sex, 'Unknown')    AS patient_sex,
    COALESCE(age_group,   'Unknown')    AS age_group
FROM patients
