from datetime import datetime, timedelta, timezone
import hashlib, hmac, os, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
def _s3_request(method: str, object_path: str, query: str = "") -> bytes:
    ak, sk = os.getenv("MINIO_ROOT_USER", "minioadmin"), os.getenv("MINIO_ROOT_PASSWORD", "MinioStrongPwd123!")
    now = datetime.now(timezone.utc); amz_date, date_stamp = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d"); ph = hashlib.sha256(b"").hexdigest()
    ch = f"host:minio:9000\nx-amz-content-sha256:{ph}\nx-amz-date:{amz_date}\n"; sh = "host;x-amz-content-sha256;x-amz-date"
    cr = "\n".join([method, object_path, query, ch, sh, ph]); scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(cr.encode("utf-8")).hexdigest()])
    sk_b = ("AWS4" + sk).encode("utf-8")
    for p in (date_stamp, "us-east-1", "s3", "aws4_request"): sk_b = hmac.new(sk_b, p.encode("utf-8"), hashlib.sha256).digest()
    sig = hmac.new(sk_b, sts.encode("utf-8"), hashlib.sha256).hexdigest()
    headers = {"x-amz-date": amz_date, "x-amz-content-sha256": ph, "Authorization": f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={sh}, Signature={sig}"}
    with urllib.request.urlopen(urllib.request.Request(f"http://minio:9000{object_path}{f'?{query}' if query else ''}", method=method, headers=headers), timeout=15) as resp: return resp.read()
def task_purge_minio(**context) -> None:
    mode = str((context.get("params") or {}).get("cleanup_mode", "1 - Supprimer les archives > 7 jours")); bucket = os.getenv("MINIO_BUCKET", "strava-incoming")
    root = ET.fromstring(_s3_request("GET", f"/{bucket}", "list-type=2")); ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}; cutoff = datetime.now(timezone.utc) - timedelta(days=7); deleted = 0
    for item in root.findall(".//s3:Contents", ns):
        key, last_mod = item.findtext("s3:Key", default="", namespaces=ns), item.findtext("s3:LastModified", default="", namespaces=ns)
        if key.startswith(("processed/", "rejected/")) and not key.endswith("/"):
            dt_obj = datetime.fromisoformat(last_mod.replace("Z", "+00:00")) if last_mod else cutoff
            if mode.startswith("2") or (mode.startswith("1") and dt_obj < cutoff):
                _s3_request("DELETE", f"/{bucket}/{urllib.parse.quote(key, safe='/')}"); deleted += 1
    print(f"[MINIO CLEANUP] {deleted} archive(s) supprimée(s) ({mode}).")
with DAG(dag_id="minio_archive_cleanup", description="Maintenance MinIO : supprimer les archives > 7 jours ou tout vider (processed/ & rejected/)", start_date=datetime(2025, 1, 1), schedule=None, catchup=False, default_args={"owner": "data-engineer", "retries": 1, "retry_delay": timedelta(minutes=1)}, params={"cleanup_mode": Param("1 - Supprimer les archives > 7 jours", type="string", enum=["1 - Supprimer les archives > 7 jours", "2 - Tout supprimer (processed/ et rejected/)"])}, tags=["sport-data-solution", "p12", "minio", "maintenance"]) as dag:
    PythonOperator(task_id="purger_archives_minio", python_callable=task_purge_minio)
