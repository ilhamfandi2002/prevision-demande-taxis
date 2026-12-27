"""Imite l'application de taxis : des chauffeurs changent de statut et de zone dans PostgreSQL, Debezium capte chaque changement.

    python simuler_chauffeurs.py --par-seconde 20 --duree 60      (duree 0 = sans fin)
"""
import argparse
import os
import random
import time

import psycopg2

ZONES_CHARGEES = [132, 138, 161, 162, 186, 230, 236, 237, 142, 79]
STATUTS = ["disponible", "disponible", "occupe", "occupe", "hors_ligne"]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--par-seconde", type=int, default=20)
    p.add_argument("--duree", type=int, default=0)
    a = p.parse_args()
    connexion = psycopg2.connect(host=os.environ["PG_HOST"], dbname=os.environ["PG_DB"], user=os.environ["PG_USER"],
                                 password=os.environ["PG_PASSWORD"])
    connexion.autocommit = True
    debut = time.time()
    with connexion.cursor() as cur:
        cur.execute("SELECT array_agg(chauffeur_id) FROM ops.chauffeurs")
        chauffeurs = cur.fetchone()[0]
        while not a.duree or time.time() - debut < a.duree:
            for _ in range(a.par_seconde):
                zone = random.choice(ZONES_CHARGEES) if random.random() < 0.3 else random.randint(1, 263)
                cur.execute("UPDATE ops.chauffeurs SET statut = %s, zone_id = %s, modifie_le = now() WHERE chauffeur_id = %s",
                            (random.choice(STATUTS), zone, random.choice(chauffeurs)))
            time.sleep(1)


if __name__ == "__main__":
    main()
