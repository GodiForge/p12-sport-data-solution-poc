from datetime import datetime, timedelta
import http.client, json, os, socket, requests
from sqlalchemy import create_engine, text
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
def _alert_slack_on_failure(context) -> None:
    alert_url = os.getenv("SLACK_ALERT_WEBHOOK_URL", "")
    if not alert_url or "VOTRE/WEBHOOK" in alert_url: return
    ti = context.get("task_instance")
    try: requests.post(alert_url, json={"text": f"🚨 *[ALERTE PIPELINE]* Échec sur `{ti.dag_id if ti else 'sport_data_pipeline'}.{ti.task_id if ti else 'unknown'}` : `{context.get('exception', 'Erreur')}`"}, timeout=10)
    except Exception: pass
class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, sp: str = "/var/run/docker.sock") -> None: super().__init__("localhost"); self.sp = sp
    def connect(self) -> None: self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); self.sock.connect(self.sp)
def _exec_in_dbt(cmd: list[str]) -> None:
    c = _UnixHTTPConnection(); h = {"Content-Type": "application/json"}
    c.request("POST", "/containers/sds_dbt/exec", body=json.dumps({"AttachStdout": True, "AttachStderr": True, "Cmd": cmd}), headers=h)
    r = c.getresponse(); b = r.read().decode("utf-8")
    if r.status != 201: raise RuntimeError(r.status)
    eid = json.loads(b)["Id"]
    c.request("POST", f"/exec/{eid}/start", body=json.dumps({"Detach": False, "Tty": True}), headers=h); print(c.getresponse().read().decode("utf-8", errors="replace"))
    c.request("GET", f"/exec/{eid}/json")
    if json.loads(c.getresponse().read().decode("utf-8")).get("ExitCode", 1) != 0: raise RuntimeError(cmd)
def _get_db_url() -> str: return f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}@{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.environ['POSTGRES_DB']}"
def _get_current_bonus_rate() -> float:
    try:
        with create_engine(_get_db_url()).connect() as conn: pct = conn.execute(text("SELECT COALESCE(MAX(bonus_rate_pct), 5.0) FROM analytics_dm.dm_employee_benefits;")).scalar()
        return round(float(pct) / 100.0, 4)
    except Exception: return 0.05
def task_manage_reset(**context) -> None:
    dr = context.get("dag_run")
    if dr and getattr(dr, "run_type", "") == "scheduled": return
    if context["params"].get("mode_execution", "").startswith("2"):
        with create_engine(_get_db_url()).begin() as conn: conn.execute(text("DELETE FROM sport_tracking.sport_activities WHERE is_live = TRUE;"))
def task_dbt_run(**context) -> None:
    dr = context.get("dag_run")
    rate = _get_current_bonus_rate() if (dr and getattr(dr, "run_type", "") == "scheduled") else (0.05 if context["params"].get("mode_execution", "").startswith("2") else float(context["params"].get("bonus_rate", 0.05)))
    _exec_in_dbt(["dbt", "run", "--vars", json.dumps({"bonus_rate": rate})])
def task_dbt_test() -> None: _exec_in_dbt(["dbt", "test"])
with DAG(dag_id="sport_data_pipeline", description="Pipeline Sport Data Solution : Calcul/Simulation Primes, Reset courses live (5 %) & 8 Tests Qualité dbt", start_date=datetime(2025, 1, 1), schedule="@daily", catchup=False, default_args={"owner": "data-engineer", "retries": 1, "retry_delay": timedelta(minutes=1), "on_failure_callback": _alert_slack_on_failure}, params={"mode_execution": Param("1 - Calculer les primes avec le taux choisi (sans toucher aux courses live)", type="string", enum=["1 - Calculer les primes avec le taux choisi (sans toucher aux courses live)", "2 - Reset complet (Supprimer les courses live + remettre le taux à 5 %)"]), "bonus_rate": Param(0.05, type="number", minimum=0.0, maximum=1.0)}, tags=["sport-data-solution", "p12", "dbt", "airflow"]) as dag:
    t1, t2, t3 = PythonOperator(task_id="preparer_etat_base", python_callable=task_manage_reset), PythonOperator(task_id="dbt_run_models", python_callable=task_dbt_run), PythonOperator(task_id="dbt_test_data_quality", python_callable=task_dbt_test)
    t1 >> t2 >> t3
