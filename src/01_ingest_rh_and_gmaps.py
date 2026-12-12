import argparse
import json
import math
import re
import time
import unicodedata
from pathlib import Path

import pandas as pd
import requests
from sqlalchemy import create_engine, text

from src.config import (
    DATABASE_URL,
    DATA_PROCESSED_DIR,
    DATA_RAW_DIR,
    GOOGLE_MAPS_API_KEY,
    load_business_rules,
)

GMAPS_CACHE_FILE = DATA_PROCESSED_DIR / "gmaps_cache.json"
ROUTES_API_URL = "https://routes.googleapis.com/directions/v2:computeRoutes"
LATTES_COORDS = (43.5681, 3.9022)
COMMUNES_COORDS = {
    "34970": (43.5681, 3.9022), "34470": (43.5636, 3.9506), "34130": (43.6156, 4.0081),
    "34000": (43.6108, 3.8767), "34070": (43.5950, 3.8500), "34080": (43.6250, 3.8200),
    "34090": (43.6350, 3.8650), "34170": (43.6361, 3.9014), "34430": (43.5767, 3.8244),
    "34750": (43.5236, 3.8608), "34250": (43.5292, 3.9306), "34280": (43.5606, 4.0853),
    "34920": (43.6472, 3.9394), "34830": (43.6572, 3.8883), "34740": (43.6611, 3.9694),
    "34670": (43.6606, 4.0133), "34690": (43.5503, 3.7764), "34880": (43.5858, 3.8056),
    "34570": (43.5839, 3.7622), "34990": (43.6131, 3.8106), "34790": (43.6475, 3.8019),
    "34980": (43.6844, 3.8469), "34730": (43.6989, 3.8644), "34820": (43.6847, 3.9283),
    "34160": (43.7336, 3.9819), "34110": (43.4478, 3.7556), "34140": (43.4256, 3.6061),
    "34560": (43.5158, 3.6933), "34660": (43.5581, 3.7189), "30900": (43.8367, 4.3601),
}


def find_excel_file(keyword: str) -> Path:
    for file_path in DATA_RAW_DIR.glob("*.xlsx"):
        if keyword.lower() in unicodedata.normalize("NFC", file_path.name).lower():
            return file_path
    raise FileNotFoundError(f"Fichier Excel '{keyword}' introuvable dans {DATA_RAW_DIR}.")


def _fallback_road_distance_km(address: str) -> float:
    match = re.search(r"\b(\d{5})\b", str(address))
    lat2, lon2 = COMMUNES_COORDS.get(match.group(1) if match else "", (43.6108, 3.8767))
    lat1, lon1 = LATTES_COORDS
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin(math.radians(lat2 - lat1) / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return round(max(1.5, 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a)) * 1.28), 2)


def get_commute_distance_km(
    api_key: str | None, origin: str, destination: str, mode: str, cache: dict
) -> tuple[float, bool]:
    source_tag = "gmaps" if api_key else "cp"
    cache_key = f"{source_tag}|{origin}|{mode}"
    if cache_key in cache:
        return float(cache[cache_key]), False

    if api_key:
        travel_mode = "WALK" if any(w in mode.lower() for w in ("marche", "course", "running")) else "BICYCLE"
        headers = {
            "Content-Type": "application/json",
            "X-Goog-Api-Key": api_key,
            "X-Goog-FieldMask": "routes.distanceMeters",
        }
        payload = {
            "origin": {"address": origin},
            "destination": {"address": destination},
            "travelMode": travel_mode,
            "languageCode": "fr",
            "units": "METRIC",
        }
        try:
            resp = requests.post(ROUTES_API_URL, json=payload, headers=headers, timeout=10)
            data = resp.json()
            if resp.status_code == 200 and data.get("routes"):
                dist_km = round(float(data["routes"][0]["distanceMeters"]) / 1000.0, 2)
                cache[cache_key] = dist_km
                time.sleep(0.05)
                return dist_km, True
        except Exception:
            pass

    dist_km = _fallback_road_distance_km(origin)
    cache[f"cp|{origin}|{mode}"] = dist_km
    return dist_km, False


def validate_commute_declaration(mode: str, distance_km: float, rules: dict) -> tuple[bool, str]:
    mode_clean = (mode or "").strip().lower()
    eligible_modes = [m.lower() for m in rules["commute_validation"]["eligible_commute_modes"]]
    if mode_clean not in eligible_modes:
        return False, "Non éligible (mode motorisé ou transports en commun)"
    if mode_clean in {"marche", "course à pied", "running", "marche/running"}:
        max_km = float(rules["commute_validation"]["walking_running_max_km"])
        return (
            (False, f"ANOMALIE : {distance_km:.2f} km > seuil {max_km} km ({mode})")
            if distance_km > max_km
            else (True, f"Valide (Marche/Running : {distance_km:.2f} km <= {max_km} km)")
        )
    max_km = float(rules["commute_validation"]["cycling_scooter_other_max_km"])
    return (
        (False, f"ANOMALIE : {distance_km:.2f} km > seuil {max_km} km ({mode})")
        if distance_km > max_km
        else (True, f"Valide (Vélo/Trottinette/Autres : {distance_km:.2f} km <= {max_km} km)")
    )


def main(full_reset: bool = False) -> None:
    rules = load_business_rules()
    office_address = rules["company"]["office_address"]

    df = pd.read_excel(find_excel_file("rh")).merge(
        pd.read_excel(find_excel_file("sport")), on="ID salarié", how="left"
    )
    df["Pratique d'un sport"] = (
        df["Pratique d'un sport"]
        .fillna("Aucun")
        .astype(str)
        .str.strip()
        .replace({"Runing": "Course à pied", "Running": "Course à pied"})
    )

    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    cache = json.loads(GMAPS_CACHE_FILE.read_text(encoding="utf-8")) if GMAPS_CACHE_FILE.exists() else {}
    api_key = GOOGLE_MAPS_API_KEY if (bool(GOOGLE_MAPS_API_KEY) and "VOTRE_CLE" not in GOOGLE_MAPS_API_KEY) else None
    eligible_modes_lower = {m.lower() for m in rules["commute_validation"]["eligible_commute_modes"]}

    distances, valids, statuses = [], [], []
    new_api_calls = 0

    for _, row in df.iterrows():
        mode = str(row["Moyen de déplacement"]).strip()
        addr = str(row["Adresse du domicile"]).strip()
        if mode.lower() not in eligible_modes_lower:
            distances.append(None)
            valids.append(False)
            statuses.append("Non éligible (mode motorisé ou transports en commun)")
        else:
            dist_km, called_api = get_commute_distance_km(api_key, addr, office_address, mode, cache)
            if called_api:
                new_api_calls += 1
            is_ok, status_msg = validate_commute_declaration(mode, dist_km, rules)
            distances.append(dist_km)
            valids.append(is_ok)
            statuses.append(status_msg)

    GMAPS_CACHE_FILE.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")

    employees_df = pd.DataFrame({
        "employee_id": df["ID salarié"].astype(int),
        "last_name": df["Nom"].astype(str).str.strip(),
        "first_name": df["Prénom"].astype(str).str.strip(),
        "birth_date": pd.to_datetime(df["Date de naissance"]).dt.date,
        "business_unit": df["BU"].astype(str).str.strip(),
        "hire_date": pd.to_datetime(df["Date d'embauche"]).dt.date,
        "annual_gross_salary": df["Salaire brut"].astype(float),
        "contract_type": df["Type de contrat"].astype(str).str.strip(),
        "paid_leave_days": df["Nombre de jours de CP"].astype(int),
        "home_address": df["Adresse du domicile"].astype(str).str.strip(),
        "commute_mode": df["Moyen de déplacement"].astype(str).str.strip(),
        "declared_sport": df["Pratique d'un sport"],
        "commute_distance_km": distances,
        "is_commute_valid": valids,
        "commute_validation_status": statuses,
    })

    employees_df.to_csv(DATA_PROCESSED_DIR / "employees_validated.csv", index=False, encoding="utf-8-sig")

    engine = create_engine(DATABASE_URL)
    if full_reset:
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE raw_hr.employees RESTART IDENTITY CASCADE;"))
        employees_df.to_sql("employees", engine, schema="raw_hr", if_exists="append", index=False)
        print(
            f"[SUCCÈS RÉIMPORT COMPLET] Base RH vidée (historique lié purgé) et rechargée : "
            f"{len(employees_df)} salariés | Trajets validés : {employees_df['is_commute_valid'].sum()} | "
            f"Appels Google Maps : {new_api_calls}"
        )
    else:
        upsert_sql = text("""
            INSERT INTO raw_hr.employees (
                employee_id, last_name, first_name, birth_date, business_unit, hire_date,
                annual_gross_salary, contract_type, paid_leave_days, home_address,
                commute_mode, declared_sport, commute_distance_km, is_commute_valid,
                commute_validation_status
            ) VALUES (
                :employee_id, :last_name, :first_name, :birth_date, :business_unit, :hire_date,
                :annual_gross_salary, :contract_type, :paid_leave_days, :home_address,
                :commute_mode, :declared_sport, :commute_distance_km, :is_commute_valid,
                :commute_validation_status
            )
            ON CONFLICT (employee_id) DO UPDATE SET
                last_name = EXCLUDED.last_name,
                first_name = EXCLUDED.first_name,
                birth_date = EXCLUDED.birth_date,
                business_unit = EXCLUDED.business_unit,
                hire_date = EXCLUDED.hire_date,
                annual_gross_salary = EXCLUDED.annual_gross_salary,
                contract_type = EXCLUDED.contract_type,
                paid_leave_days = EXCLUDED.paid_leave_days,
                home_address = EXCLUDED.home_address,
                commute_mode = EXCLUDED.commute_mode,
                declared_sport = EXCLUDED.declared_sport,
                commute_distance_km = EXCLUDED.commute_distance_km,
                is_commute_valid = EXCLUDED.is_commute_valid,
                commute_validation_status = EXCLUDED.commute_validation_status;
        """)
        records = employees_df.where(pd.notnull(employees_df), None).to_dict(orient="records")
        with engine.begin() as conn:
            conn.execute(upsert_sql, records)
        print(
            f"[SUCCÈS UPSERT RH] {len(employees_df)} salariés synchronisés (activités conservées) | "
            f"Trajets validés : {employees_df['is_commute_valid'].sum()} | "
            f"Nouveaux appels Google Maps : {new_api_calls}"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--full-reset", action="store_true", help="Vide raw_hr.employees avant réimport complet")
    args = parser.parse_args()
    main(full_reset=args.full_reset)