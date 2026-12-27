"""Compare les résultats de deux versions de la logique, après un rejeu Kappa.

    python comparer_versions.py            v1 contre v2
Le découpage change, pas les courses : les totaux par heure doivent être égaux.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from commun import postgres  # noqa: E402

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("versions", nargs="*", default=["v1", "v2"])
    a, b = p.parse_args().versions
    with postgres() as cur:
        for v in (a, b):
            cur.execute("SELECT count(DISTINCT secteur), count(*), coalesce(sum(courses), 0), round(sum(revenu)::numeric, 2) "
                        "FROM serving.demande_horaire WHERE version = %s", (v,))
            print("{} : {} secteurs, {} lignes, {} courses, {} $".format(v, *cur.fetchone()))
        cur.execute("""SELECT count(*), count(*) FILTER (WHERE x.n IS DISTINCT FROM y.n)
                       FROM (SELECT heure, sum(courses) n FROM serving.demande_horaire WHERE version = %s GROUP BY 1) x
                       FULL JOIN (SELECT heure, sum(courses) n FROM serving.demande_horaire WHERE version = %s GROUP BY 1) y USING (heure)""", (a, b))
        heures, ecarts = cur.fetchone()
    print(f"{heures} heures comparées, {ecarts} différente(s)")
    sys.exit(1 if ecarts else 0)
