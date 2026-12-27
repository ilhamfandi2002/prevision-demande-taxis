"""Envoie les vraies courses dans Kafka, comme si elles arrivaient maintenant.

    python rejouer_courses.py                              tout l'historique, le plus vite possible
    python rejouer_courses.py --mois 2024-03 --vitesse 600 --depuis 2024-03-31T17:00   10 minutes de courses par seconde
    python rejouer_courses.py --mois 2024-01 --max 5000 --abimer 0.2     20 % de messages abîmés, pour montrer la quarantaine

Rien n'est corrigé ici : Bronze doit recevoir les données telles quelles, erreurs comprises.
"""
import argparse
import json
import os
import random
import time
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import Producer

COURSES = Path(os.getenv("COURSES", "/data/courses"))
CHAMPS = {"tpep_pickup_datetime": "depart", "tpep_dropoff_datetime": "arrivee", "PULocationID": "zone_depart",
          "DOLocationID": "zone_arrivee", "passenger_count": "passagers", "trip_distance": "distance",
          "fare_amount": "tarif", "total_amount": "montant"}


def abimer(message: dict) -> dict | str:
    """Un défaut au hasard parmi ceux que les règles de qualité doivent attraper."""
    return random.choice([
        {**message, "montant": -message["montant"] - 1},
        {**message, "zone_depart": 999},
        {**message, "depart": None},
        {**message, "arrivee": "2001-01-01T00:00:00"},
        '{"depart": "message coupé',
    ])


def lire(fichier: Path, depuis: str | None):
    """Les courses d'un mois dans l'ordre des départs, par paquets pour ne pas saturer la mémoire."""
    table = pq.read_table(fichier, columns=list(CHAMPS)).rename_columns(list(CHAMPS.values())).sort_by("depart")
    mois = fichier.stem.rsplit("_", 1)[1]
    for paquet in table.to_batches(max_chunksize=50_000):
        for ligne in paquet.to_pylist():
            if depuis and ligne["depart"].isoformat() < depuis:
                continue
            instant = ligne["depart"]
            ligne["depart"], ligne["arrivee"] = instant.isoformat(), ligne["arrivee"].isoformat()
            yield instant, {**ligne, "mois_fichier": mois}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mois", nargs="*", help="mois à envoyer, par exemple 2024-01 ; sans ce choix, tous")
    p.add_argument("--vitesse", type=float, default=0, help="secondes de courses envoyées par seconde ; 0 = au plus vite")
    p.add_argument("--depuis", help="ignorer les courses parties avant cette heure")
    p.add_argument("--max", type=int, default=0, help="nombre de courses à envoyer ; 0 = toutes")
    p.add_argument("--abimer", type=float, default=0, help="part de messages abîmés exprès, entre 0 et 1")
    a = p.parse_args()

    fichiers = sorted(COURSES.glob("yellow_tripdata_*.parquet"))
    if a.mois:
        fichiers = [f for f in fichiers if f.stem.rsplit("_", 1)[1] in a.mois]
    if not fichiers:
        raise SystemExit(f"Aucun fichier de courses dans {COURSES} : lancer d'abord scripts/telecharger_donnees.py")

    producteur = Producer({"bootstrap.servers": os.getenv("KAFKA", "kafka:9092"), "enable.idempotence": True,
                           "linger.ms": 50, "compression.type": "zstd", "queue.buffering.max.messages": 200_000})
    envoyes, premier, debut = 0, None, time.time()
    for fichier in fichiers:
        print("envoi de", fichier.name, flush=True)
        for instant, message in lire(fichier, a.depuis):
            # Quelques courses portent une date absurde (2002, 2009...) : envoyées aussi, mais sans régler le rythme sur elles.
            if a.vitesse and instant.strftime("%Y-%m") == message["mois_fichier"]:
                premier = premier or instant
                attente = debut + (instant - premier).total_seconds() / a.vitesse - time.time()
                if attente > 0:
                    producteur.poll(0)
                    time.sleep(attente)
            contenu = abimer(message) if a.abimer and random.random() < a.abimer else message
            valeur = contenu if isinstance(contenu, str) else json.dumps(contenu)
            while True:
                try:
                    producteur.produce("courses.brutes", key=str(message["zone_depart"]), value=valeur)
                    break
                except BufferError:   # file d'attente pleine : laisser Kafka suivre
                    producteur.poll(0.5)
            envoyes += 1
            if envoyes % 1000 == 0:
                producteur.poll(0)
            if envoyes % 500_000 == 0:
                print(f"  {envoyes:,} courses envoyées", flush=True)
            if a.max and envoyes >= a.max:
                break
        if a.max and envoyes >= a.max:
            break
    if producteur.flush(120):
        raise SystemExit("Kafka n'a pas confirmé tous les messages.")
    print(f"Terminé : {envoyes:,} courses en {time.time() - debut:.0f} s")


if __name__ == "__main__":
    main()
