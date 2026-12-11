SELECT * FROM {{ ref('dm_employee_benefits') }} WHERE commute_validation_status LIKE 'ANOMALIE%'
