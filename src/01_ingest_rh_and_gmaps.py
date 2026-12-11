import json, math, re, time, unicodedata
from pathlib import Path
import pandas as pd
import requests
from sqlalchemy import create_engine, text
from src.config import DATABASE_URL, DATA_PROCESSED_DIR, DATA_RAW_DIR, GOOGLE_MAPS_API_KEY, load_business_rules
GMAPS_CACHE_FILE, ROUTES_API_URL, LATTES_COORDS = DATA_PROCESSED_DIR / "gmaps_cache.json", "https://routes.googleapis.com/directions/v2:computeRoutes", (43.5681, 3.9022)
COMMUNES_COORDS = {"34970": (43.5681, 3.9022), "34470": (43.5636, 3.9506), "34130": (43.6156, 4.0081), "34000": (43.6108, 3.8767), "34070": (43.5950, 3.8500), "34080": (43.6250, 3.8200), "34090": (43.6350, 3.8650), "34170": (43.6361, 3.9014), "34430": (43.5767, 3.8244), "34750": (43.5236, 3.8608), "34250": (43.5292, 3.9306), "34280": (43.5606, 4.0853), "34920": (43.6472, 3.9394), "34830": (43.6572, 3.8883), "34740": (43.6611, 3.9694), "34670": (43.6606, 4.0133), "34690": (43.5503, 3.7764), "34880": (43.5858, 3.8056), "34570": (43.5839, 3.7622), "34990": (43.6131, 3.8106), "34790": (43.6475, 3.8019), "34980": (43.6844, 3.8469), "34730": (43.6989, 3.8644), "34820": (43.6847, 3.9283), "34160": (43.7336, 3.9819), "34110": (43.4478, 3.7556), "34140": (43.4256, 3.6061), "34560": (43.5158, 3.6933), "34660": (43.5581, 3.7189), "30900": (43.8367, 4.3601)}
def find_excel_file(keyword: str) -> Path:
    for fp in DATA_RAW_DIR.glob("*.xlsx"):
        if keyword.lower() in unicodedata.normalize("NFC", fp.name).lower():
            return fp
    raise FileNotFoundError(keyword)
def _fallback_road_distance_km(address: str) -> float:
    m = re.search(r"\b(\d{5})\b", str(address))
    lat2, lon2 = COMMUNES_COORDS.get(m.group(1) if m else "", (43.6108, 3.8767))
    lat1, lon1 = LATTES_COORDS
    a = math.sin(math.radians(lat2 - lat1) / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return round(max(1.5, 2 * 6371.0 * math.atan2(math.sqrt(a), math.sqrt(1 - a)) * 1.28), 2)
def get_commute_distance_km(api_key: str | None, origin: str, destination: str, mode: str, cache: dict) -> float:
    ck = f"{'gmaps' if api_key else 'cp'}|{origin}|{mode}"
    if ck in cache: return float(cache[ck])
    if api_key:
        try:
            resp = requests.post(ROUTES_API_URL, json={"origin": {"address": origin}, "destination": {"address": destination}, "travelMode": "WALK" if any(w in mode.lower() for w in ("marche", "course", "running")) else "BICYCLE", "languageCode": "fr", "units": "METRIC"}, headers={"Content-Type": "application/json", "X-Goog-Api-Key": api_key, "X-Goog-FieldMask": "routes.distanceMeters"}, timeout=10)
            if resp.status_code == 200 and resp.json().get("routes"):
                dk = round(float(resp.json()["routes"][0]["distanceMeters"]) / 1000.0, 2); cache[ck] = dk; time.sleep(0.05); return dk
        except Exception: pass
    dk = _fallback_road_distance_km(origin); cache[f"cp|{origin}|{mode}"] = dk; return dk
def validate_commute_declaration(mode: str, distance_km: float, rules: dict) -> tuple[bool, str]:
    mc = (mode or "").strip().lower()
    if mc not in [m.lower() for m in rules["commute_validation"]["eligible_commute_modes"]]: return False, "Non éligible (mode motorisé ou transports en commun)"
    mk = float(rules["commute_validation"]["walking_running_max_km" if mc in {"marche", "course à pied", "running", "marche/running"} else "cycling_scooter_other_max_km"])
    return (False, f"ANOMALIE : {distance_km:.2f} km > seuil {mk} km ({mode})") if distance_km > mk else (True, f"Valide ({mode} : {distance_km:.2f} km <= {mk} km)")
def main() -> None:
    rules = load_business_rules(); office = rules["company"]["office_address"]
    df = pd.read_excel(find_excel_file("rh")).merge(pd.read_excel(find_excel_file("sport")), on="ID salarié", how="left")
    df["Pratique d'un sport"] = df["Pratique d'un sport"].fillna("Aucun").astype(str).str.strip().replace({"Runing": "Course à pied", "Running": "Course à pied"})
    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    cache = json.loads(GMAPS_CACHE_FILE.read_text(encoding="utf-8")) if GMAPS_CACHE_FILE.exists() else {}
    api_key = GOOGLE_MAPS_API_KEY if (bool(GOOGLE_MAPS_API_KEY) and "VOTRE_CLE" not in GOOGLE_MAPS_API_KEY) else None
    elig = {m.lower() for m in rules["commute_validation"]["eligible_commute_modes"]}
    dists, vals, stats = [], [], []
    for _, r in df.iterrows():
        m, a = str(r["Moyen de déplacement"]).strip(), str(r["Adresse du domicile"]).strip()
        if m.lower() not in elig: dists.append(None); vals.append(False); stats.append("Non éligible (mode motorisé ou transports en commun)")
        else:
            dk = get_commute_distance_km(api_key, a, office, m, cache); ok, st = validate_commute_declaration(m, dk, rules)
            dists.append(dk); vals.append(ok); stats.append(st)
    GMAPS_CACHE_FILE.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
    emp_df = pd.DataFrame({"employee_id": df["ID salarié"].astype(int), "last_name": df["Nom"].astype(str).str.strip(), "first_name": df["Prénom"].astype(str).str.strip(), "birth_date": pd.to_datetime(df["Date de naissance"]).dt.date, "business_unit": df["BU"].astype(str).str.strip(), "hire_date": pd.to_datetime(df["Date d'embauche"]).dt.date, "annual_gross_salary": df["Salaire brut"].astype(float), "contract_type": df["Type de contrat"].astype(str).str.strip(), "paid_leave_days": df["Nombre de jours de CP"].astype(int), "home_address": df["Adresse du domicile"].astype(str).str.strip(), "commute_mode": df["Moyen de déplacement"].astype(str).str.strip(), "declared_sport": df["Pratique d'un sport"], "commute_distance_km": dists, "is_commute_valid": vals, "commute_validation_status": stats})
    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn: conn.execute(text("TRUNCATE TABLE raw_hr.employees RESTART IDENTITY CASCADE;"))
    emp_df.to_sql("employees", engine, schema="raw_hr", if_exists="append", index=False)
    print(f"[SUCCÈS] {len(emp_df)} salariés chargés | Trajets validés : {emp_df['is_commute_valid'].sum()}")
if __name__ == "__main__": main()
