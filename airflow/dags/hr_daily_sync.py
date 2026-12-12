from datetime import datetime, timedelta
import http.client
import json
import os
import socket
import requests
from sqlalchemy import create_engine, text

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator


def _alert_slack_on_failure(context) -> None:
    alert_url = os.getenv("SLACK_ALERT_WEBHOOK_URL", "")
    if not alert_url or "VOTRE/WEBHOOK" in alert_url:
        return
    ti = context.get("task_instance")
    payload = {
        "text": (
            f"🚨 *[ALERTE PIPELINE RH]* Échec sur "
            f"`{ti.dag_id if ti else 'hr_daily_sync'}.{ti.task_id if ti else 'unknown'}` : "
            f"`{context.get('exception', 'Erreur')}`"
        )
    }
    try:
        requests.post(alert_url, json=payload, timeout=10)
    except Exception:
        pass


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str = "/var/run/docker.sock") -> None:
        super().__init__("localhost")
        self.socket_path = socket_path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self.socket_path)


def _docker_req(method: str, path: str, body: str | None = None) -> tuple[int, str]:
    conn = _UnixHTTPConnection()
    headers = {"Content-Type": "application/json"} if body is not None else {}
    conn.request(method, path, body=body, headers=headers)
    res = conn.getresponse()
    data = res.read().decode("utf-8", errors="replace")
    conn.close()
    return res.status, data


def _exec_in_container(container: str, cmd: list[str]) -> None:
    workdir = "/dbt_project" if "dbt" in container else "/app"
    status, body = _docker_req(
        "POST",
        f"/containers/{container}/exec",
        json.dumps({
            "AttachStdout": True,
            "AttachStderr": True,
            "WorkingDir": workdir,
            "Cmd": cmd,
        }),
    )
    if status != 201:
        raise RuntimeError(f"Impossible de joindre {container} ({status}) : {body}")
    exec_id = json.loads(body)["Id"]

    st_start, out_start = _docker_req(
        "POST",
        f"/exec/{exec_id}/start",
        json.dumps({"Detach": False, "Tty": True}),
    )
    if out_start:
        print(out_start)
    if st_start not in (200, 201):
        raise RuntimeError(f"Échec démarrage exec dans {container} ({st_start})")

    st_info, body_info = _docker_req("GET", f"/exec/{exec_id}/json")
    if st_info != 200:
        raise RuntimeError(f"Impossible de lire le statut exec dans {container} ({st_info}) : {body_info}")

    exit_code = json.loads(body_info).get("ExitCode", 1)
    if exit_code != 0:
        raise RuntimeError(f"Échec commande dans {container} (code {exit_code}) : {' '.join(cmd)}")


def _get_current_bonus_rate() -> float:
    try:
        url = (
            f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
            f"@{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.environ['POSTGRES_DB']}"
        )
        with create_engine(url).connect() as conn:
            pct = conn.execute(
                text("SELECT COALESCE(MAX(bonus_rate_pct), 5.0) FROM analytics_dm.dm_employee_benefits;")
            ).scalar()
        return round(float(pct) / 100.0, 4)
    except Exception:
        return 0.05


def task_sync_rh_and_gmaps(**context) -> None:
    dag_run = context.get("dag_run")
    is_scheduled = dag_run and getattr(dag_run, "run_type", "") == "scheduled"
    mode = str((context.get("params") or {}).get("sync_mode", "1"))

    if not is_scheduled and (mode.startswith("2") or mode.startswith("3")):
        _exec_in_container("sds_python_consumer", ["python", "-m", "src.01_ingest_rh_and_gmaps", "--full-reset"])
    else:
        _exec_in_container("sds_python_consumer", ["python", "-m", "src.01_ingest_rh_and_gmaps"])


def task_regenerate_history_if_requested(**context) -> None:
    dag_run = context.get("dag_run")
    is_scheduled = dag_run and getattr(dag_run, "run_type", "") == "scheduled"
    mode = str((context.get("params") or {}).get("sync_mode", "1"))

    if not is_scheduled and mode.startswith("3"):
        print("[MODE 3] Régénération des 3 600 activités historiques Strava (02_generate_strava_history)...")
        _exec_in_container("sds_python_consumer", ["python", "-m", "src.02_generate_strava_history"])
    else:
        print("[SKIP] Historique Strava non régénéré dans ce mode.")


def task_dbt_run() -> None:
    rate = _get_current_bonus_rate()
    _exec_in_container("sds_dbt", ["dbt", "run", "--vars", json.dumps({"bonus_rate": rate})])


def task_dbt_test() -> None:
    _exec_in_container("sds_dbt", ["dbt", "test"])


with DAG(
    dag_id="hr_daily_sync",
    description="Synchronisation RH quotidienne à 02h00 (UPSERT, Réimport RH seul, ou Reset complet POC avec 3 600 activités)",
    start_date=datetime(2026, 12, 12),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineer",
        "retries": 0,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": _alert_slack_on_failure,
    },
    params={
        "sync_mode": Param(
            "1 - Synchronisation UPSERT (Mises à jour & nouveaux salariés, conserve les activités)",
            type="string",
            enum=[
                "1 - Synchronisation UPSERT (Mises à jour & nouveaux salariés, conserve les activités)",
                "2 - Réimport RH seul (⚠️ Vide la table RH ET supprime l'historique sportif lié)",
                "3 - Réinitialisation complète POC (Vide RH + recharge RH + régénère les 3 600 activités Strava)",
            ],
        ),
    },
    tags=["sport-data-solution", "p12", "rh", "gmaps", "daily"],
) as dag:
    t1 = PythonOperator(task_id="sync_rh_et_calcul_trajets", python_callable=task_sync_rh_and_gmaps)
    t2 = PythonOperator(task_id="regenerer_historique_strava", python_callable=task_regenerate_history_if_requested)
    t3 = PythonOperator(task_id="dbt_run_models", python_callable=task_dbt_run)
    t4 = PythonOperator(task_id="dbt_test_data_quality", python_callable=task_dbt_test)

    t1 >> t2 >> t3 >> t4