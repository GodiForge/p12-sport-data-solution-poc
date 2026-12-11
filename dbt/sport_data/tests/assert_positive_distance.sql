SELECT id, employee_id, sport_type, distance_m FROM {{ ref('stg_activities') }} WHERE distance_m IS NOT NULL AND distance_m <= 0
