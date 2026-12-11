import argparse, importlib, re, subprocess
from src.config import PROJECT_ROOT
live_mod = importlib.import_module("src.06_insert_live_activity"); RULES_PATH = PROJECT_ROOT / "config/business_rules.yaml"
def _set_bonus_rate(rate: float) -> None:
    RULES_PATH.write_text(re.sub(r"(commute_bonus_rate:\s*)([0-9]+(?:\.[0-9]+)?)", rf"\g<1>{rate:.2f}", RULES_PATH.read_text(encoding="utf-8")), encoding="utf-8")
def _run_docker_dbt(rate: float) -> None:
    subprocess.run(["docker", "exec", "sds_dbt", "dbt", "run", "--vars", f'{{"bonus_rate": {rate}}}'], check=True); subprocess.run(["docker", "exec", "sds_dbt", "dbt", "test"], check=True)
def run_live(rate: float = 0.08) -> None:
    live_mod.insert_live_activity("Juliette Mendes", "Course à pied", 10800, 46, "Belle course à pied !"); _set_bonus_rate(rate); _run_docker_dbt(rate)
def run_reset() -> None:
    live_mod.rollback_live_activities(); _set_bonus_rate(0.05); _run_docker_dbt(0.05)
if __name__ == "__main__":
    p = argparse.ArgumentParser(); g = p.add_mutually_exclusive_group(required=True); g.add_argument("--live", action="store_true"); g.add_argument("--reset", action="store_true"); p.add_argument("--rate", type=float, default=0.08); a = p.parse_args()
    run_live(rate=a.rate) if a.live else run_reset()
