"""Résumé d'exécution et contrôles qualité, écrits dans audit/ (un dossier par run_id)."""
from pyspark.sql import Row, functions as F

FLAGS = ["flag_missing_error_code", "flag_error_code_mismatch",
         "flag_deployment_after_event", "flag_deployment_unknown", "flag_sla_mismatch",
         "flag_team_mismatch", "flag_service_unknown", "flag_region_mismatch"]


def compter_drapeaux(events):
    exprs = [F.sum(F.col(f).cast("int")).alias(f) for f in FLAGS]
    r = events.agg(F.count("*").alias("_total"), *exprs).first().asDict()
    return r.pop("_total"), {k: int(v or 0) for k, v in r.items()}


def lignes_controles(run_id, lus, raisons, total_events, drapeaux, sorties):
    lignes = []
    for nom, n in sorted(raisons.items()):
        lignes.append(Row(run_id=run_id, check_type="rejet", check_name=nom,
                          value=int(n), pct=round(100.0 * n / lus, 3) if lus else 0.0))
    for nom, n in drapeaux.items():
        lignes.append(Row(run_id=run_id, check_type="drapeau", check_name=nom, value=int(n),
                          pct=round(100.0 * n / total_events, 3) if total_events else 0.0))
    for nom, n in sorties.items():
        lignes.append(Row(run_id=run_id, check_type="sortie", check_name=nom,
                          value=int(n), pct=None))
    return lignes


def afficher(resume, controles):
    print("\n" + "=" * 78 + "\nRÉSUMÉ D'EXÉCUTION DORA\n" + "=" * 78)
    for k, v in resume.items():
        print(f"  {k:<34} {v}")
    print("-" * 78)
    for c in controles:
        pct = "" if c.pct is None else f"({c.pct} %)"
        print(f"  [{c.check_type:<7}] {c.check_name:<44} {c.value:>9} {pct}")
    print("=" * 78)
