import subprocess, time, requests
from minio import Minio
from src.config import DATA_SAMPLES_DIR, DEBEZIUM_URL, MINIO_BUCKET, MINIO_ENDPOINT, MINIO_ROOT_PASSWORD, MINIO_ROOT_USER, POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER
CONNECTOR_NAME = "sds-postgres-activities-connector"
def register_minio_native_events() -> None:
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ROOT_USER, secret_key=MINIO_ROOT_PASSWORD, secure=False)
    for _ in range(20):
        try:
            if not client.bucket_exists(MINIO_BUCKET): client.make_bucket(MINIO_BUCKET)
            break
        except Exception: time.sleep(2)
    if DATA_SAMPLES_DIR.exists():
        for sf in DATA_SAMPLES_DIR.glob("*"):
            if sf.is_file():
                try: client.stat_object(MINIO_BUCKET, f"samples/{sf.name}")
                except Exception: client.fput_object(MINIO_BUCKET, f"samples/{sf.name}", str(sf))
    cmd = f"CLI=$(command -v mcli || command -v mc); $CLI alias set local http://localhost:9000 {MINIO_ROOT_USER} {MINIO_ROOT_PASSWORD} >/dev/null && $CLI event add local/{MINIO_BUCKET} arn:minio:sqs::PRIMARY:kafka --event put --ignore-existing"
    res = subprocess.run(["docker", "exec", "sds_minio", "sh", "-c", cmd], capture_output=True, text=True)
    if res.returncode != 0: raise RuntimeError(res.stderr or res.stdout)
def register_debezium_connector(max_retries: int = 30) -> None:
    payload = {"name": CONNECTOR_NAME, "config": {"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres", "database.port": "5432", "database.user": POSTGRES_USER, "database.password": POSTGRES_PASSWORD, "database.dbname": POSTGRES_DB, "topic.prefix": "sds", "table.include.list": "sport_tracking.sport_activities", "plugin.name": "pgoutput", "publication.name": "dbz_publication", "publication.autocreate.mode": "filtered", "slot.name": "sds_debezium_slot", "tombstones.on.delete": "false"}}
    for _ in range(max_retries):
        try:
            r = requests.get(f"{DEBEZIUM_URL}/connectors/{CONNECTOR_NAME}", timeout=5)
            if r.status_code == 200: return
            if r.status_code == 404 and requests.post(f"{DEBEZIUM_URL}/connectors", json=payload, timeout=10).status_code in (200, 201): return
        except Exception: pass
        time.sleep(3)
    raise RuntimeError("Erreur Debezium")
if __name__ == "__main__": register_minio_native_events(); register_debezium_connector()
