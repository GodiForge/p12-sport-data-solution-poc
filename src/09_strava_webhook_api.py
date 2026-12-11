from datetime import datetime
import io
import json
import os
from typing import Annotated, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from minio import Minio
from pydantic import BaseModel, ConfigDict, Field, StrictFloat, StrictInt, StrictStr, field_validator
import requests
from sqlalchemy import create_engine, text

from src.config import (
    DATABASE_URL,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_ROOT_PASSWORD,
    MINIO_ROOT_USER,
    SLACK_ALERT_WEBHOOK_URL,
    STRAVA_WEBHOOK_VERIFY_TOKEN,
)

app = FastAPI(
    title="Sport Data Solution — Ingestion Webhook Strava (V2)",
    description="Point d'entrée HTTP en amont : valide le schéma métier (Pydantic + référentiels PostgreSQL), alerte #alertes-pipeline en cas de rejet et dépose le JSON dans MinIO.",
    version="2.0.0",
)


def _get_minio() -> Minio:
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ROOT_USER,
        secret_key=MINIO_ROOT_PASSWORD,
        secure=False,
    )


def _quarantine_and_alert_slack(endpoint: str, raw_body: object, erreurs_fr: list[dict]) -> str | None:
    rej_key: str | None = None
    try:
        client = _get_minio()
        if not client.bucket_exists(MINIO_BUCKET):
            client.make_bucket(MINIO_BUCKET)
        rej_key = f"rejected/webhook_rejete_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.json"
        archive_payload = {
            "endpoint": endpoint,
            "rejected_at": datetime.now().isoformat(),
            "erreurs": erreurs_fr,
            "payload_recu": raw_body,
        }
        raw_bytes = json.dumps(archive_payload, ensure_ascii=False, indent=2, default=str).encode("utf-8")
        client.put_object(
            MINIO_BUCKET,
            rej_key,
            io.BytesIO(raw_bytes),
            length=len(raw_bytes),
            content_type="application/json",
        )
    except Exception as exc:
        print(f"[MINIO REJECTED ERREUR] {exc}", flush=True)

    alert_url = (os.getenv("SLACK_ALERT_WEBHOOK_URL") or SLACK_ALERT_WEBHOOK_URL or "").strip()
    if alert_url and "VOTRE/WEBHOOK" not in alert_url:
        details = "\n".join(f"• *{e['champ']}* : {e['erreur']}" for e in erreurs_fr)
        msg = (
            f"🚨 *ALERTE WEBHOOK API (FastAPI) — COURSE NON ENREGISTRÉE* 🚨\n"
            f"• *Endpoint :* `POST {endpoint}`\n"
            f"• *Quarantaine MinIO :* `{rej_key or 'non archivé'}`\n"
            f"• *Anomalie(s) détectée(s) :*\n{details}\n"
            f"👉 _Requête bloquée dès l'entrée API. Aucune donnée écrite dans PostgreSQL ni Power BI._"
        )
        try:
            requests.post(alert_url, json={"text": msg}, timeout=8).raise_for_status()
            print("[ALERTE SLACK OK] Notification publiée dans #alertes-pipeline.", flush=True)
        except Exception as exc:
            print(f"[ALERTE SLACK ERREUR] {exc}", flush=True)

    return rej_key


@app.exception_handler(RequestValidationError)
async def french_validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    erreurs_fr = []
    for err in exc.errors():
        champ = " -> ".join(str(loc) for loc in err.get("loc", []) if loc != "body")
        err_type = err.get("type", "")
        msg = err.get("msg", "")

        if err_type == "value_error":
            message_fr = msg.replace("Value error, ", "")
        elif err_type == "greater_than":
            limit = err.get("ctx", {}).get("gt", 0)
            message_fr = f"La valeur doit être strictement supérieure à {limit}."
        elif err_type == "greater_than_equal":
            limit = err.get("ctx", {}).get("ge", 0)
            message_fr = f"La valeur doit être supérieure ou égale à {limit}."
        elif err_type == "less_than_equal":
            limit = err.get("ctx", {}).get("le", "")
            message_fr = f"La valeur doit être inférieure ou égale à {limit}."
        elif err_type in ("int_type", "int_parsing"):
            message_fr = "Ce champ doit être un nombre entier en minutes (sans guillemets)."
        elif err_type in ("float_type", "float_parsing"):
            message_fr = "Ce champ doit être un nombre numérique en km (sans guillemets)."
        elif err_type == "string_type":
            message_fr = "Ce champ doit être un texte entre guillemets."
        elif err_type == "extra_forbidden":
            message_fr = "Champ inconnu non autorisé dans le JSON."
        elif err_type == "missing":
            message_fr = "Ce champ est obligatoire."
        else:
            message_fr = msg

        erreurs_fr.append({"champ": champ or "requête", "erreur": message_fr})

    rej_key = _quarantine_and_alert_slack(request.url.path, exc.body, erreurs_fr)

    return JSONResponse(
        status_code=422,
        content={
            "statut": "Requête rejetée (erreur de validation)",
            "quarantaine_minio": rej_key,
            "erreurs": erreurs_fr,
        },
    )


class StravaWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    employee_name: StrictStr = Field(default="Juliette Mendes", min_length=3, max_length=120)
    sport_type: StrictStr = Field(default="Course à pied", min_length=2, max_length=100)
    distance_km: Annotated[StrictInt | StrictFloat, Field(ge=0.0, le=300.0)] = 10.8
    duration_min: Annotated[StrictInt, Field(gt=0, le=1440)] = 46
    comment: Optional[StrictStr] = Field(default="Belle course à pied !", max_length=500)

    @field_validator("employee_name")
    @classmethod
    def validate_employee_in_hr(cls, value: str) -> str:
        clean_name = value.strip()
        engine = create_engine(DATABASE_URL)
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT first_name, last_name FROM raw_hr.employees "
                    "WHERE LOWER(TRIM(first_name || ' ' || last_name)) = LOWER(:full_name) LIMIT 1"
                ),
                {"full_name": clean_name},
            ).fetchone()
        if not row:
            raise ValueError(
                f"Salarié '{clean_name}' introuvable dans la base PostgreSQL (table raw_hr.employees)."
            )
        return f"{row[0]} {row[1]}"

    @field_validator("sport_type")
    @classmethod
    def validate_sport_in_db(cls, value: str) -> str:
        clean_sport = value.strip()
        engine = create_engine(DATABASE_URL)
        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT DISTINCT sport_type FROM sport_tracking.sport_activities ORDER BY sport_type")
            ).fetchall()
        valid_sports = [r[0] for r in rows if r[0]]
        for official_sport in valid_sports:
            if clean_sport.lower() == official_sport.lower():
                return official_sport
        raise ValueError(
            f"Sport '{clean_sport}' non reconnu en base. Sports autorisés : {', '.join(valid_sports)}."
        )


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "sds_fastapi", "target_bucket": MINIO_BUCKET}


@app.get("/webhook/strava")
def verify_strava_webhook(
    hub_mode: str = Query(default="", alias="hub.mode"),
    hub_challenge: str = Query(default="", alias="hub.challenge"),
    hub_verify_token: str = Query(default="", alias="hub.verify_token"),
) -> dict:
    expected = STRAVA_WEBHOOK_VERIFY_TOKEN or "VOTRE_STRAVA_VERIFY_TOKEN"
    if hub_mode == "subscribe" and hub_verify_token == expected:
        return {"hub.challenge": hub_challenge}
    raise HTTPException(status_code=403, detail="Token de vérification Strava invalide.")


@app.post("/webhook/strava")
def receive_strava_activity(payload: StravaWebhookPayload) -> dict:
    data = payload.model_dump()
    raw_bytes = json.dumps(data, ensure_ascii=False).encode("utf-8")
    obj_name = f"strava_webhook_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.json"
    client = _get_minio()
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
    client.put_object(
        MINIO_BUCKET,
        obj_name,
        io.BytesIO(raw_bytes),
        length=len(raw_bytes),
        content_type="application/json",
    )
    return {"status": "accepted", "bucket": MINIO_BUCKET, "object": obj_name, "data": data}
