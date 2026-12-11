import argparse
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from src.config import DATABASE_URL
def insert_live_activity(employee_name: str, sport: str, distance_m: int | None, duration_min: int, comment: str | None) -> None:
    engine = create_engine(DATABASE_URL); parts = employee_name.strip().split(" ", 1); fn, ln = parts[0], (parts[1] if len(parts) > 1 else "")
    with engine.begin() as conn:
        row = conn.execute(text("SELECT employee_id FROM raw_hr.employees WHERE LOWER(first_name) = LOWER(:fn) AND (:ln = '' OR LOWER(last_name) = LOWER(:ln)) LIMIT 1"), {"fn": fn, "ln": ln}).fetchone()
        if not row: raise ValueError(employee_name)
        edt = datetime.now().replace(microsecond=0)
        conn.execute(text("INSERT INTO sport_tracking.sport_activities (employee_id, start_date, sport_type, distance_m, end_date, comment, is_live) VALUES (:eid, :sdt, :sp, :d, :edt, :c, TRUE)"), {"eid": row[0], "sdt": edt - timedelta(minutes=duration_min), "sp": sport, "d": distance_m, "edt": edt, "c": comment})
def rollback_live_activities() -> None:
    with create_engine(DATABASE_URL).begin() as conn: conn.execute(text("DELETE FROM sport_tracking.sport_activities WHERE is_live = TRUE;"))
if __name__ == "__main__":
    p = argparse.ArgumentParser(); p.add_argument("--rollback", action="store_true"); a = p.parse_args()
    rollback_live_activities() if a.rollback else insert_live_activity("Juliette Mendes", "Course à pied", 10800, 46, "Belle course à pied !")
