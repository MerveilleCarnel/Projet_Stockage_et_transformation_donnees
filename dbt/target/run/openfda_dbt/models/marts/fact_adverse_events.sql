
  
    

        create or replace transient table OPENFDA_DW.ANALYTICS_ANALYTICS.fact_adverse_events
         as
        (-- models/marts/fact_adverse_events.sql
-- Table de faits centrale : signalements d'effets indésirables

WITH events AS (
    SELECT * FROM OPENFDA_DW.ANALYTICS_RAW.stg_adverse_events
),

dim_drug AS (
    SELECT * FROM OPENFDA_DW.ANALYTICS_ANALYTICS.dim_drug
),

dim_patient AS (
    SELECT * FROM OPENFDA_DW.ANALYTICS_ANALYTICS.dim_patient
),

dim_reaction AS (
    SELECT * FROM OPENFDA_DW.ANALYTICS_ANALYTICS.dim_reaction
),

dim_date AS (
    SELECT * FROM OPENFDA_DW.ANALYTICS_ANALYTICS.dim_date
)

SELECT
    -- Clé primaire
    e.report_id,

    -- Clés étrangères (jointures sur les dimensions)
    d.drug_id,
    p.patient_profile_id,
    r.reaction_id,
    dt.date_id,

    -- Métriques
    e.patient_age,
    e.reaction_count,
    e.report_country,

    -- Indicateurs de gravité
    e.is_serious,
    e.caused_death,
    e.caused_hospitalization,

    -- Date de chargement
    CURRENT_TIMESTAMP()                     AS loaded_at

FROM events e

LEFT JOIN dim_drug d
    ON e.drug_name = d.drug_name

LEFT JOIN dim_patient p
    ON e.patient_sex = p.patient_sex
    AND e.age_group  = p.age_group

LEFT JOIN dim_reaction r
    ON e.reaction_name = r.reaction_name

LEFT JOIN dim_date dt
    ON e.event_date = dt.event_date
        );
      
  