from datetime import datetime, timedelta
import http.client
import io
import json
import os
import socket
import time
from urllib.parse import unquote_plus

from kafka import KafkaConsumer
from minio import Minio
from minio.commonconfig import CopySource
import pandas as pd
import requests
from sqlalchemy import create_engine, text

from src.config import (
    DATABASE_URL,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CDC_TOPIC,
    KAFKA_MINIO_TOPIC,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_ROOT_PASSWORD,
    MINIO_ROOT_USER,
    SLACK_ALERT_WEBHOOK_URL,
    SLACK_WEBHOOK_URL,
)


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str = "/var/run/docker.sock") -> None:
        super().__init__("localhost")
        self.socket_path = socket_path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self.socket_path)


def _exec_in_dbt(cmd: list[str]) -> None:
    if not os.path.exists("/var/run/docker.sock"):
        return
    conn = _UnixHTTPConnection()
    headers = {"Content-Type": "application/json"}
    conn.request(
        "POST",
        "/containers/sds_dbt/exec",
        body=json.dumps({"AttachStdout": True, "AttachStderr": True, "Cmd": cmd}),
        headers=headers,
    )
    res = conn.getresponse()
    body = res.read().decode("utf-8")
    if res.status == 201:
        exec_id = json.loads(body)["Id"]
        conn.request(
            "POST",
            f"/exec/{exec_id}/start",
            body=json.dumps({"Detach": False, "Tty": True}),
            headers=headers,
        )
        conn.getresponse().read()


def _send_rejection_alert(filename: str, rejected_key: str, reasons: list[str]) -> None:
    alert_url = (os.getenv("SLACK_ALERT_WEBHOOK_URL") or SLACK_ALERT_WEBHOOK_URL or "").strip()
    if not alert_url or "VOTRE/WEBHOOK" in alert_url:
        print(f"[ALERTE SLACK IGNORÉE] SLACK_ALERT_WEBHOOK_URL absent pour {filename}", flush=True)
        return

    details = "\n".join(f"• {r}" for r in reasons)
    msg = (
        f"🚨 *ALERTE INGESTION MINIO — FICHIER REJETÉ* 🚨\n"
        f"• *Fichier source :* `{filename}`\n"
        f"• *Archive quarantaine :* `{rejected_key}`\n"
        f"• *Anomalie(s) détectée(s) :*\n{details}\n"
        f"👉 _Aucune ligne invalide insérée dans PostgreSQL. Power BI reste protégé._"
    )
    try:
        resp = requests.post(alert_url, json={"text": msg}, timeout=10)
        resp.raise_for_status()
        print(f"[ALERTE SLACK ENVOYÉE] Notification publiée dans #alertes-pipeline pour {filename}.", flush=True)
    except Exception as exc:
        print(f"[ALERTE SLACK ERREUR] Échec envoi Slack : {exc}", flush=True)


def _parse_payload(filename: str, raw_bytes: bytes) -> list[dict]:
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    items: list[dict] = []
    if ext == "json":
        payload = json.loads(raw_bytes.decode("utf-8"))
        for r in (payload if isinstance(payload, list) else [payload]):
            items.append({
                "employee_name": str(r.get("employee_name", "")).strip(),
                "sport_type": str(r.get("sport_type", "Course à pied")).strip(),
                "distance_km": float(r.get("distance_km", 0) or 0),
                "duration_min": int(float(r.get("duration_min", 0) or 0)),
                "comment": str(r["comment"]).strip() if r.get("comment") else None,
            })
    elif ext == "csv":
        for _, r in pd.read_csv(io.BytesIO(raw_bytes)).iterrows():
            items.append({
                "employee_name": str(r.get("employee_name", "")).strip(),
                "sport_type": str(r.get("sport_type", "Course à pied")).strip(),
                "distance_km": float(r.get("distance_km", 0) or 0),
                "duration_min": int(float(r.get("duration_min", 0) or 0)),
                "comment": None if pd.isna(r.get("comment")) else str(r.get("comment")).strip(),
            })
    elif ext == "log":
        for raw_line in raw_bytes.decode("utf-8").splitlines():
            parts = [p.strip() for p in raw_line.strip().split("|")]
            if len(parts) >= 5 and not raw_line.strip().startswith("#"):
                items.append({
                    "employee_name": parts[1],
                    "sport_type": parts[2],
                    "distance_km": float(parts[3] or 0),
                    "duration_min": int(float(parts[4] or 0)),
                    "comment": parts[5] if len(parts) >= 6 and parts[5] else None,
                })
    return items


def _archive_and_remove(minio_client: Minio, bucket: str, key: str, folder: str) -> str:
    base_name = key.rsplit("/", 1)[-1]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    dest_key = f"{folder}/{ts}_{base_name}"
    minio_client.copy_object(bucket, dest_key, CopySource(bucket, key))
    minio_client.remove_object(bucket, key)
    return dest_key


def _handle_minio_s3_event(minio_client: Minio, engine, payload: dict) -> None:
    for rec in (payload.get("Records") or []):
        event_name = str(rec.get("eventName", ""))
        if "Copy" in event_name:
            continue

        s3_info = rec.get("s3", {})
        bucket = s3_info.get("bucket", {}).get("name", MINIO_BUCKET)
        key = unquote_plus(s3_info.get("object", {}).get("key", ""))

        # Traiter uniquement les fichiers déposés à la racine du bucket (jamais processed/, rejected/, samples/)
        if not key or "/" in key or not key.lower().endswith((".json", ".csv", ".log")):
            continue

        try:
            resp = minio_client.get_object(bucket, key)
            raw_bytes = resp.read()
            resp.close()
            resp.release_conn()
        except Exception:
            continue

        try:
            items = _parse_payload(key, raw_bytes)
        except Exception as exc:
            rej_key = _archive_and_remove(minio_client, bucket, key, "rejected")
            _send_rejection_alert(key, rej_key, [f"Erreur de format / parsing : {exc}"])
            continue

        if not items:
            rej_key = _archive_and_remove(minio_client, bucket, key, "rejected")
            _send_rejection_alert(key, rej_key, ["Fichier vide ou aucune activité exploitable."])
            continue

        with engine.connect() as conn:
            employees = conn.execute(
                text("SELECT employee_id, first_name, last_name FROM raw_hr.employees")
            ).fetchall()

        valid_rows: list[dict] = []
        errors: list[str] = []

        for idx, item in enumerate(items, start=1):
            emp_name = item["employee_name"]
            dist_km = float(item["distance_km"])
            dur_min = int(item["duration_min"])

            parts = emp_name.split(" ", 1)
            fn_q = parts[0].lower() if parts and parts[0] else ""
            ln_q = parts[1].lower() if len(parts) > 1 else ""
            match = [
                r for r in employees
                if fn_q and r[1].lower() == fn_q and (not ln_q or r[2].lower() == ln_q)
            ]

            if not match:
                errors.append(f"Ligne {idx} : salarié inconnu ('{emp_name}')")
            if dist_km < 0:
                errors.append(f"Ligne {idx} ({emp_name}) : distance négative ({dist_km} km)")
            if dur_min <= 0:
                errors.append(f"Ligne {idx} ({emp_name}) : durée invalide ({dur_min} min)")

            if match and dist_km >= 0 and dur_min > 0:
                valid_rows.append({
                    "eid": match[0][0],
                    "sport": item["sport_type"],
                    "dist": int(round(dist_km * 1000)) if dist_km > 0 else None,
                    "dur": dur_min,
                    "comm": item["comment"],
                })

        if errors:
            rej_key = _archive_and_remove(minio_client, bucket, key, "rejected")
            _send_rejection_alert(key, rej_key, errors)
            continue

        with engine.begin() as conn:
            for row in valid_rows:
                end_dt = datetime.now().replace(microsecond=0)
                conn.execute(
                    text("""
                        INSERT INTO sport_tracking.sport_activities
                            (employee_id, start_date, sport_type, distance_m, end_date, comment, is_live)
                        VALUES
                            (:eid, :s_dt, :sport, :dist, :e_dt, :comm, TRUE)
                    """),
                    {
                        "eid": row["eid"],
                        "s_dt": end_dt - timedelta(minutes=row["dur"]),
                        "sport": row["sport"],
                        "dist": row["dist"],
                        "e_dt": end_dt,
                        "comm": row["comm"],
                    },
                )

        print(f"[MINIO -> BDD] {len(valid_rows)} activité(s) insérée(s) depuis {key}", flush=True)
        _archive_and_remove(minio_client, bucket, key, "processed")


def _format_slack_message(
    full_name: str, sport_type: str, distance_m: int | None, duration_min: int, comment: str | None
) -> str:
    if distance_m and distance_m > 0:
        dist_str = f"{distance_m / 1000.0:.1f}".replace(".", ",")
        msg = (
            f"Bravo {full_name} ! Tu viens de parcourir {dist_str} km ({sport_type}) "
            f"en {duration_min} min ! Quelle énergie ! 🏅"
        )
    else:
        msg = (
            f"Magnifique {full_name} ! Une séance de {sport_type} de {duration_min} min terminée ! "
            f"Quelle régularité ! 💪"
        )
    if comment and str(comment).strip():
        msg += f'\n("{str(comment).strip()}") 🏕️'
    return msg


def _handle_debezium_cdc_event(engine, payload: dict, auto_dbt: bool) -> None:
    event = payload.get("payload") if isinstance(payload.get("payload"), dict) else payload
    after = event.get("after")
    op = event.get("op")
    if not after or op not in ("c", "r") or not after.get("is_live"):
        return

    emp_id = after.get("employee_id")
    sport_type = after.get("sport_type", "Sport")
    distance_m = after.get("distance_m")
    comment = after.get("comment") or ""
    start_us = after.get("start_date", 0)
    end_us = after.get("end_date", 0)
    dur_min = (
        max(1, int(round((end_us - start_us) / 60_000_000)))
        if (isinstance(start_us, (int, float)) and isinstance(end_us, (int, float)) and end_us > start_us)
        else 45
    )

    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT first_name, last_name FROM raw_hr.employees WHERE employee_id = :eid"),
            {"eid": emp_id},
        ).fetchone()
    full_name = f"{row[0]} {row[1]}" if row else f"Salarié #{emp_id}"

    print(f"[CDC -> SLACK] Nouvelle activité détectée : {full_name} ({sport_type})", flush=True)
    msg = _format_slack_message(full_name, sport_type, distance_m, dur_min, comment)
    webhook = (os.getenv("SLACK_WEBHOOK_URL") or SLACK_WEBHOOK_URL or "").strip()
    if "[SILENT]" not in str(comment) and webhook and "VOTRE/WEBHOOK" not in webhook:
        try:
            resp = requests.post(webhook, json={"text": msg}, timeout=10)
            resp.raise_for_status()
            print(f"[SLACK OK] Publié dans #avantages-sportifs pour {full_name}.", flush=True)
        except Exception as exc:
            print(f"[SLACK ERREUR] Échec envoi Slack : {exc}", flush=True)

    if auto_dbt:
        with engine.connect() as conn:
            pct = conn.execute(
                text("SELECT COALESCE(MAX(bonus_rate_pct), 5.0) FROM analytics_dm.dm_employee_benefits;")
            ).scalar()
        rate = round(float(pct or 5.0) / 100.0, 4)
        _exec_in_dbt(["dbt", "run", "--vars", json.dumps({"bonus_rate": rate})])
        _exec_in_dbt(["dbt", "test"])


def run_event_consumer() -> None:
    minio_client = Minio(
        MINIO_ENDPOINT, access_key=MINIO_ROOT_USER, secret_key=MINIO_ROOT_PASSWORD, secure=False
    )
    engine = create_engine(DATABASE_URL)
    auto_dbt = os.getenv("AUTO_DBT_RUN", "true").lower() == "true"

    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_MINIO_TOPIC,
                KAFKA_CDC_TOPIC,
                bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                metadata_max_age_ms=5000,
                group_id="sds_unified_event_consumer_v4",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
            )
            break
        except Exception:
            time.sleep(3)

    print(f"[EVENT CONSUMER 100% PUSH] Abonné à '{KAFKA_MINIO_TOPIC}' + '{KAFKA_CDC_TOPIC}'...", flush=True)
    for message in consumer:
        payload = message.value
        if not payload or not isinstance(payload, dict):
            continue
        try:
            if message.topic == KAFKA_MINIO_TOPIC:
                _handle_minio_s3_event(minio_client, engine, payload)
            elif message.topic == KAFKA_CDC_TOPIC:
                _handle_debezium_cdc_event(engine, payload, auto_dbt)
        except Exception as exc:
            print(f"[ERREUR KAFKA] {message.topic} : {exc}", flush=True)


if __name__ == "__main__":
    run_event_consumer()
