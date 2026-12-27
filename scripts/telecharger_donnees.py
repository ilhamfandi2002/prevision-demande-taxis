"""Télécharge les données publiques : courses de taxi (NYC TLC), zones, et météo horaire (NOAA, Central Park).

    python scripts/telecharger_donnees.py                     janvier 2024 seulement (environ 50 Mo)
    python scripts/telecharger_donnees.py 2024-01 2024-02 2024-03

N'utilise que la bibliothèque standard de Python. Un fichier déjà présent n'est pas retéléchargé.
"""
import csv
import io
import sys
import urllib.request
from pathlib import Path

DONNEES = Path(__file__).resolve().parent.parent / "data"
TLC = "https://d37ci6vzurychx.cloudfront.net"
NOAA = "https://noaa-global-hourly-pds.s3.amazonaws.com/{annee}/72505394728.csv"   # station de Central Park
COLONNES_METEO = ["DATE", "REPORT_TYPE", "TMP", "AA1", "WND"]


def lire(url: str) -> bytes:
    print("téléchargement", url, flush=True)
    with urllib.request.urlopen(url, timeout=300) as reponse:
        return reponse.read()


def enregistrer(chemin: Path, contenu: bytes) -> None:
    """Écrit d'abord à côté : un téléchargement coupé ne laisse pas un fichier incomplet."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    temporaire = chemin.with_suffix(".partiel")
    temporaire.write_bytes(contenu)
    temporaire.replace(chemin)


def meteo(annee: str) -> bytes:
    """Garde les colonnes utiles : le fichier d'origine en a plus de 80."""
    lignes = csv.DictReader(io.StringIO(lire(NOAA.format(annee=annee)).decode("utf-8")))
    sortie = io.StringIO()
    ecrire = csv.DictWriter(sortie, COLONNES_METEO, extrasaction="ignore", lineterminator="\n")
    ecrire.writeheader()
    ecrire.writerows(lignes)
    return sortie.getvalue().encode()


def main(mois: list[str]) -> None:
    fichiers = {DONNEES / "reference/taxi_zone_lookup.csv": lambda: lire(f"{TLC}/misc/taxi_zone_lookup.csv")}
    for m in mois:
        nom = f"yellow_tripdata_{m}.parquet"
        fichiers[DONNEES / "courses" / nom] = lambda nom=nom: lire(f"{TLC}/trip-data/{nom}")
        fichiers[DONNEES / f"reference/meteo_{m[:4]}.csv"] = lambda annee=m[:4]: meteo(annee)
    for chemin, obtenir in fichiers.items():
        if chemin.exists():
            print("déjà présent", chemin.name)
        else:
            enregistrer(chemin, obtenir())
    print("Données prêtes dans", DONNEES)


if __name__ == "__main__":
    main(sys.argv[1:] or ["2024-01"])
