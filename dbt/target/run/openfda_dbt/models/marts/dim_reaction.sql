
  
    

        create or replace transient table OPENFDA_DW.ANALYTICS_ANALYTICS.dim_reaction
         as
        (-- models/marts/dim_reaction.sql
-- Table de dimension : types de réactions indésirables

WITH reactions AS (
    SELECT DISTINCT
        reaction_name,
        reaction_outcome
    FROM OPENFDA_DW.ANALYTICS_RAW.stg_adverse_events
    WHERE reaction_name IS NOT NULL
)

SELECT
    md5(cast(coalesce(cast(reaction_name as TEXT), '_dbt_utils_surrogate_key_null_') as TEXT)) AS reaction_id,
    reaction_name,
    COALESCE(reaction_outcome, 'Unknown') AS reaction_outcome
FROM reactions
        );
      
  