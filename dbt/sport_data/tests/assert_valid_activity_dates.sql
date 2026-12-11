SELECT id, employee_id, start_date, end_date FROM {{ ref('stg_activities') }} WHERE end_date <= start_date
