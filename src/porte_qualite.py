"""Porte qualité : arrête la chaîne si un des derniers lots est KO, pour ne pas entraîner un modèle sur des données douteuses.

    python porte_qualite.py --depuis 2026-01-01T06:00:00+00:00       lots terminés depuis cette heure
Code de sortie : 0 = on continue, 1 = lot KO, 99 = aucune course reçue (Airflow saute la suite).
"""
import argparse
import sys

from commun import VERSION_ACTIVE, postgres


def lots_ko(depuis: str) -> tuple[int, list]:
    with postgres() as cur:
        cur.execute("SELECT count(*) FROM suivi.lots WHERE version = %s AND termine_le >= %s", (VERSION_ACTIVE, depuis))
        total = cur.fetchone()[0]
        cur.execute("""SELECT l.lot, string_agg(r.regle || ' (' || r.defauts || ')', ', ' ORDER BY r.defauts DESC)
                       FROM suivi.lots l JOIN suivi.regles r USING (version, lot)
                       WHERE l.version = %s AND l.termine_le >= %s AND l.statut = 'KO' AND NOT r.succes AND r.severite = 'bloquant'
                       GROUP BY l.lot ORDER BY l.lot""", (VERSION_ACTIVE, depuis))
        return total, cur.fetchall()


def aucune_course() -> bool:
    with postgres() as cur:
        cur.execute("SELECT NOT EXISTS (SELECT 1 FROM serving.demande_horaire WHERE version = %s)", (VERSION_ACTIVE,))
        return cur.fetchone()[0]


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--depuis", required=True)
    total, mauvais = lots_ko(p.parse_args().depuis)
    for lot, regles in mauvais:
        print(f"lot {lot} KO : {regles}")
    if mauvais:
        raise SystemExit("Chaîne arrêtée : corriger la source, puis relancer. Les mauvaises lignes sont déjà en quarantaine.")
    if aucune_course():
        print("Aucune course dans la plateforme : envoyer d'abord des courses avec scripts/rejouer_courses.py")
        sys.exit(99)
    print(f"{total} nouveau(x) lot(s), aucun KO")
