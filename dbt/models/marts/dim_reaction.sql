-- models/marts/dim_reaction.sql
-- Table de dimension : types de réactions indésirables

WITH reactions AS (
    SELECT DISTINCT
        reaction_name,
        reaction_outcome
    FROM {{ ref('stg_adverse_events') }}
    WHERE reaction_name IS NOT NULL
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['reaction_name']) }} AS reaction_id,
    reaction_name,
    COALESCE(reaction_outcome, 'Unknown') AS reaction_outcome
FROM reactions
