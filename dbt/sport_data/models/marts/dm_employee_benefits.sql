{% set bonus_rate = var('bonus_rate', 0.05) | float %}
{% set wellness_days = var('wellness_days', 5) | int %}
{% set min_act = var('min_activities_per_year', 15) | int %}
WITH agg_12m AS (
    SELECT employee_id, COUNT(*)::int AS activities_12m, ROUND(SUM(distance_km)::numeric, 2) AS total_distance_km_12m, ROUND((SUM(duration_min) / 60.0)::numeric, 2) AS total_duration_hours_12m
    FROM {{ ref('stg_activities') }} WHERE start_date >= NOW() - INTERVAL '365 days' GROUP BY employee_id
)
SELECT e.*, COALESCE(a.activities_12m, 0) AS activities_12m, COALESCE(a.total_distance_km_12m, 0.00) AS total_distance_km_12m, COALESCE(a.total_duration_hours_12m, 0.00) AS total_duration_hours_12m, ROUND(({{ bonus_rate }} * 100)::numeric, 2) AS bonus_rate_pct, e.is_commute_valid AS is_bonus_eligible, CASE WHEN e.is_commute_valid THEN ROUND((e.annual_gross_salary * {{ bonus_rate }})::numeric, 2) ELSE 0.00 END AS annual_bonus_eur, (COALESCE(a.activities_12m, 0) >= {{ min_act }}) AS is_wellness_eligible, CASE WHEN COALESCE(a.activities_12m, 0) >= {{ min_act }} THEN {{ wellness_days }} ELSE 0 END AS wellness_days_granted, ROUND(((e.annual_gross_salary / 218.0) * CASE WHEN COALESCE(a.activities_12m, 0) >= {{ min_act }} THEN {{ wellness_days }} ELSE 0 END)::numeric, 2) AS estimated_wellness_cost_eur, ROUND((CASE WHEN e.is_commute_valid THEN (e.annual_gross_salary * {{ bonus_rate }}) ELSE 0 END + ((e.annual_gross_salary / 218.0) * CASE WHEN COALESCE(a.activities_12m, 0) >= {{ min_act }} THEN {{ wellness_days }} ELSE 0 END))::numeric, 2) AS total_advantage_cost_eur, NOW() AS last_computed_at
FROM {{ ref('stg_employees') }} e LEFT JOIN agg_12m a ON e.employee_id = a.employee_id
