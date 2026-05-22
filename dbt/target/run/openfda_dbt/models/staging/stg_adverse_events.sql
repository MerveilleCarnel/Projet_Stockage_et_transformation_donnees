
  create or replace   view OPENFDA_DW.ANALYTICS_RAW.stg_adverse_events
  
   as (
    -- models/staging/stg_adverse_events.sql
-- Vue de staging : nettoyage final et sélection des colonnes utiles

WITH source AS (
    SELECT * FROM OPENFDA_DW.RAW.adverse_events_raw
),

staged AS (
    SELECT
        -- Identifiants
        report_id,
        receive_date_formatted          AS event_date,
        receive_year                    AS event_year,
        receive_month                   AS event_month,
        report_country,

        -- Patient
        patient_age,
        patient_sex_label               AS patient_sex,
        age_group,

        -- Médicament
        drug_name_clean                 AS drug_name,
        drug_indication,
        drug_route_label                AS drug_route,

        -- Réaction
        reaction_primary_clean          AS reaction_name,
        reaction_outcome_label          AS reaction_outcome,
        reaction_count,

        -- Gravité
        is_serious,
        caused_death,
        caused_hospitalization

    FROM source
    WHERE report_id IS NOT NULL
)

SELECT * FROM staged
  );

