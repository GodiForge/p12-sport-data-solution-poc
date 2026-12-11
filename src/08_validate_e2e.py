import importlib, io, json, subprocess, time, requests
from minio import Minio
from sqlalchemy import create_engine, text
from src.config import DATABASE_URL, DATA_PROCESSED_DIR, DEBEZIUM_URL, MINIO_BUCKET, MINIO_ENDPOINT, MINIO_ROOT_PASSWORD, MINIO_ROOT_USER, SLACK_ALERT_WEBHOOK_URL, SLACK_WEBHOOK_URL
demo = importlib.import_module("src.07_demo_controller")
def check_docker_containers() -> None:
    running = set(subprocess.check_output(["docker", "ps", "--format", "{{.Names}}"], text=True, encoding="utf-8").strip().splitlines())
    expected = {"sds_postgres", "sds_minio", "sds_kafka", "sds_debezium", "sds_dbt", "sds_python_consumer", "sds_fastapi", "sds_airflow"}
    assert not (expected - running) and "sds_minio_watcher" not in running
    assert requests.get("http://localhost:8000/health", timeout=5).status_code == 200
    print("[TEST 1/7 OK] Les 8 conteneurs autonomes (dont sds_fastapi :8000) sont actifs :", sorted(running))
def check_native_events_and_debezium() -> None:
    res = requests.get(f"{DEBEZIUM_URL}/connectors/sds-postgres-activities-connector/status", timeout=10)
    assert res.status_code == 200 and res.json().get("connector", {}).get("state") == "RUNNING"
    assert Minio(MINIO_ENDPOINT, access_key=MINIO_ROOT_USER, secret_key=MINIO_ROOT_PASSWORD, secure=False).bucket_exists(MINIO_BUCKET)
    ev = subprocess.run(["docker", "exec", "sds_minio", "sh", "-c", f"(mcli event list local/{MINIO_BUCKET} 2>/dev/null || mc event list local/{MINIO_BUCKET})"], capture_output=True, text=True)
    assert "arn:minio:sqs::PRIMARY:kafka" in ev.stdout
    print("[TEST 2/7 OK] Push S3 natif MinIO -> Kafka & Debezium CDC (RUNNING) opérationnels.")
def check_airflow_dag() -> None:
    for _ in range(30):
        res = subprocess.run(["docker", "exec", "sds_airflow", "airflow", "dags", "list"], capture_output=True, text=True)
        try:
            if res.returncode == 0 and "sport_data_pipeline" in res.stdout and "minio_archive_cleanup" in res.stdout and requests.get("http://localhost:8080/health", timeout=5).status_code == 200:
                print("[TEST 3/7 OK] Airflow opérationnel & DAGs 'sport_data_pipeline' + 'minio_archive_cleanup' chargés."); return
        except Exception: pass
        time.sleep(3)
    raise RuntimeError("Airflow indisponible")
def check_database_and_datamart(exp_act: int, exp_rate: float) -> dict:
    with create_engine(DATABASE_URL).connect() as conn:
        ec = conn.execute(text("SELECT COUNT(*) FROM raw_hr.employees;")).scalar()
        ac = conn.execute(text("SELECT COUNT(*) FROM sport_tracking.sport_activities;")).scalar()
        dm = conn.execute(text("SELECT COUNT(*), MAX(bonus_rate_pct), ROUND(SUM(annual_bonus_eur)::numeric, 2) FROM analytics_dm.dm_employee_benefits;")).fetchone()
    assert ec == 161 and ac == exp_act and dm[0] == 161 and float(dm[1]) == exp_rate
    return {"employees": ec, "activities": ac, "bonus_rate_pct": float(dm[1]), "total_bonus_eur": float(dm[2])}
def main() -> None:
    check_docker_containers(); check_native_events_and_debezium(); check_airflow_dag()
    assert SLACK_WEBHOOK_URL.startswith("https://hooks.slack.com/services/") and SLACK_ALERT_WEBHOOK_URL.startswith("https://hooks.slack.com/services/")
    print("[TEST 4/7 OK] Webhooks Slack configurés.")
    subprocess.run(["docker", "exec", "sds_dbt", "dbt", "test"], check=True)
    s_init = check_database_and_datamart(3600, 5.0); print(f"[TEST 5/7 OK] État initial validé : {s_init}")
    payload = {"employee_name": "Juliette Mendes", "sport_type": "Course à pied", "distance_km": 10.8, "duration_min": 46, "comment": "[SILENT] Test E2E FastAPI -> S3"}
    assert requests.post("http://localhost:8000/webhook/strava", json=payload, timeout=10).status_code == 200
    for _ in range(15):
        time.sleep(2)
        if check_database_and_datamart(3601, 5.0)["activities"] == 3601: break
    s_live = check_database_and_datamart(3601, 5.0); print(f"[TEST 6/7 OK] Flux FastAPI -> MinIO S3 Push -> Kafka -> PostgreSQL -> Debezium validé : {s_live}")
    demo.run_reset(); s_reset = check_database_and_datamart(3600, 5.0); print(f"[TEST 7/7 OK] État RESET validé : {s_reset}")
    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_PROCESSED_DIR / "e2e_validation_report.json").write_text(json.dumps({"status": "PASSED", "containers": 8, "initial": s_init, "streaming_live": s_live, "reset": s_reset}, indent=2), encoding="utf-8")
    print("\n[SUCCÈS TOTAL] Tous les tests E2E 100 % Push S3 + FastAPI (8 conteneurs) ont réussi !")
if __name__ == "__main__": main()
