import os
from pathlib import Path
import yaml
from dotenv import load_dotenv
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if (PROJECT_ROOT / ".env").exists():
    load_dotenv(PROJECT_ROOT / ".env", override=False)
DATA_RAW_DIR, DATA_SAMPLES_DIR, DATA_PROCESSED_DIR, RULES_FILE = PROJECT_ROOT / "data/raw", PROJECT_ROOT / "data/samples", PROJECT_ROOT / "data/processed", PROJECT_ROOT / "config/business_rules.yaml"
def load_business_rules() -> dict:
    with open(RULES_FILE, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)
POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB = os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"], os.environ["POSTGRES_DB"]
POSTGRES_HOST, POSTGRES_PORT = os.getenv("POSTGRES_HOST", "localhost"), int(os.getenv("POSTGRES_PORT", "5432"))
DATABASE_URL = f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
GOOGLE_MAPS_API_KEY, SLACK_WEBHOOK_URL, SLACK_ALERT_WEBHOOK_URL = os.getenv("GOOGLE_MAPS_API_KEY", "").strip(), os.getenv("SLACK_WEBHOOK_URL", "").strip(), os.getenv("SLACK_ALERT_WEBHOOK_URL", "").strip()
MINIO_ENDPOINT, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD, MINIO_BUCKET = os.getenv("MINIO_ENDPOINT", "localhost:9000").strip(), os.environ["MINIO_ROOT_USER"].strip(), os.environ["MINIO_ROOT_PASSWORD"].strip(), os.getenv("MINIO_BUCKET", "strava-incoming").strip()
KAFKA_BOOTSTRAP_SERVERS, DEBEZIUM_URL, KAFKA_MINIO_TOPIC, KAFKA_CDC_TOPIC = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").strip(), os.getenv("DEBEZIUM_URL", "http://localhost:8083").strip(), os.getenv("KAFKA_MINIO_TOPIC", "sds.minio.events").strip(), os.getenv("KAFKA_CDC_TOPIC", "sds.sport_tracking.sport_activities").strip()
STRAVA_CLIENT_ID, STRAVA_CLIENT_SECRET, STRAVA_REFRESH_TOKEN, STRAVA_WEBHOOK_VERIFY_TOKEN = os.getenv("STRAVA_CLIENT_ID", "").strip(), os.getenv("STRAVA_CLIENT_SECRET", "").strip(), os.getenv("STRAVA_REFRESH_TOKEN", "").strip(), os.getenv("STRAVA_WEBHOOK_VERIFY_TOKEN", "").strip()
