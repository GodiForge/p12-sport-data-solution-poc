from datetime import datetime, timedelta
import random, pandas as pd
from sqlalchemy import create_engine, text
from src.config import DATABASE_URL, load_business_rules
SPORT_PROFILES = {"Course à pied": (True, 3000, 18000, 1200, 6300), "Randonnée": (True, 6000, 22000, 5400, 18000), "Natation": (True, 800, 3500, 1500, 4500), "Triathlon": (True, 15000, 55000, 3600, 12600), "Équitation": (True, 4000, 15000, 2700, 7200), "Vélo": (True, 10000, 65000, 2400, 10800), "Tennis": (False, None, None, 3600, 7200), "Football": (False, None, None, 3600, 5400), "Rugby": (False, None, None, 4200, 6000), "Badminton": (False, None, None, 2700, 5400), "Voile": (False, None, None, 5400, 14400), "Judo": (False, None, None, 3600, 5400), "Boxe": (False, None, None, 2700, 5400), "Escalade": (False, None, None, 3600, 9000), "Tennis de table": (False, None, None, 2400, 4800), "Basketball": (False, None, None, 3600, 5400)}
SAMPLE_COMMENTS = [None, None, None, "Super séance après le travail !", "Reprise du sport :)", "Randonnée de St Guilhem le désert, je vous la conseille c'est top", "Sortie matinale autour des étangs de Lattes, météo parfaite.", "Bon rythme aujourd'hui, objectif 15 activités largement atteint !", "Séance entre collègues de la pause midi 💪"]
def generate_strava_history() -> None:
    rules = load_business_rules(); months, target = int(rules["simulation"]["history_months"]), int(rules["simulation"]["target_total_activities"]); rng = random.Random(int(rules["simulation"].get("random_seed", 42)))
    engine = create_engine(DATABASE_URL); employees = pd.read_sql("SELECT employee_id, declared_sport FROM raw_hr.employees", engine)
    weights = [rng.uniform(2.5, 5.5) if emp["declared_sport"] != "Aucun" else rng.uniform(0.1, 1.0) for _, emp in employees.iterrows()]
    now = datetime.now().replace(second=0, microsecond=0); start_w = now - timedelta(days=30 * months); sec_w = int((now - start_w).total_seconds())
    records, emp_list, sports = [], employees.to_dict(orient="records"), list(SPORT_PROFILES.keys())
    for _ in range(target):
        emp = rng.choices(emp_list, weights=weights, k=1)[0]; decl = emp["declared_sport"]
        sp = decl if (decl in SPORT_PROFILES and rng.random() < 0.80) else rng.choice(sports)
        hd, dmin, dmax, tmin, tmax = SPORT_PROFILES[sp]; sdt = start_w + timedelta(seconds=rng.randint(0, sec_w - tmax))
        if sdt.weekday() < 5 and sdt.hour < 6: sdt = sdt.replace(hour=rng.choice([7, 8, 12, 17, 18, 19]))
        records.append({"employee_id": int(emp["employee_id"]), "start_date": sdt, "sport_type": sp, "distance_m": rng.randint(dmin, dmax) if hd else None, "end_date": sdt + timedelta(seconds=rng.randint(tmin, tmax)), "comment": rng.choice(SAMPLE_COMMENTS), "is_live": False})
    records.sort(key=lambda r: r["start_date"])
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sport_tracking.sport_activities RESTART IDENTITY;"))
        conn.execute(text("INSERT INTO sport_tracking.sport_activities (employee_id, start_date, sport_type, distance_m, end_date, comment, is_live) VALUES (:employee_id, :start_date, :sport_type, :distance_m, :end_date, :comment, :is_live)"), records)
    print(f"[SUCCÈS] {len(records)} activités historiques générées.")
if __name__ == "__main__": generate_strava_history()
