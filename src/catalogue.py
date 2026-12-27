"""Publie le catalogue de métadonnées et le lignage dans Marquez, au format ouvert OpenLineage.

    python catalogue.py                 publie dans Marquez
    python catalogue.py --verifier      vérifie seulement que chaque colonne existante est décrite

Les descriptions viennent de config/catalogue.json et champs.json ; les colonnes et types sont lus dans les vraies tables Delta.
"""
import argparse
import json
import os
import uuid
from datetime import datetime, timezone

import requests
from delta.tables import DeltaTable

from commun import RACINE, Tables, creer_spark

ESPACE = "urbanflow"
PRODUCTEUR = "https://urbanflow.local/catalogue"
SCHEMAS = "https://openlineage.io/spec/facets/"


def facette(nom: str, version: str, **contenu) -> dict:
    return {"_producer": PRODUCTEUR, "_schemaURL": f"{SCHEMAS}{version}/{nom}.json", **contenu}


def decrire(spark, tables: Tables, catalogue: dict, champs: dict) -> tuple[dict, list[str]]:
    """Jeux de données OpenLineage, et liste des colonnes sans description."""
    jeux, oublis = {}, []
    for nom, fiche in catalogue["tables"].items():
        colonnes = [{"name": c, "type": "string", "description": d} for c, d in fiche.get("champs", {}).items()]
        if "table" in fiche:
            chemin = getattr(tables, fiche["table"])
            if not DeltaTable.isDeltaTable(spark, chemin):
                print(f"{nom} n'existe pas encore : ignorée")
                continue
            for c in spark.read.format("delta").load(chemin).schema:
                if c.name not in champs:
                    oublis.append(f"{nom}.{c.name}")
                colonnes.append({"name": c.name, "type": c.dataType.simpleString(), "description": champs.get(c.name, "")})
        texte = (f"{fiche['description']}. Couche : {fiche['couche']}. Responsable : {fiche['responsable']}. "
                 f"Sensibilité : {fiche['sensibilite']}. Conservation : {fiche['conservation']}.")
        jeux[nom] = {"namespace": ESPACE, "name": nom, "facets": {
            "schema": facette("SchemaDatasetFacet", "1-1-1", fields=colonnes),
            "documentation": facette("DocumentationDatasetFacet", "1-0-1", description=texte)}}
    return jeux, oublis


def publier(url: str, catalogue: dict, jeux: dict) -> None:
    session = requests.Session()
    session.put(f"{url}/api/v1/namespaces/{ESPACE}", json={"ownerName": "equipe-urbanflow",
                "description": "Plateforme décisionnelle UrbanFlow"}, timeout=30).raise_for_status()
    for etiquette in {f["couche"] for f in catalogue["tables"].values()} | {"donnee_personnelle"}:
        session.put(f"{url}/api/v1/tags/{etiquette}", json={"description": etiquette}, timeout=30).raise_for_status()
    for nom, t in catalogue["traitements"].items():
        run = str(uuid.uuid4())
        for etat in ("START", "COMPLETE"):
            evenement = {
                "eventType": etat, "eventTime": datetime.now(timezone.utc).isoformat(), "producer": PRODUCTEUR,
                "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
                "run": {"runId": run},
                "job": {"namespace": ESPACE, "name": nom, "facets": {
                    "documentation": facette("DocumentationJobFacet", "1-0-1", description=f"{t['description']} ({t['code']})")}},
                "inputs": [jeux[n] for n in t["entrees"] if n in jeux],
                "outputs": [jeux[n] for n in t["sorties"] if n in jeux]}
            session.post(f"{url}/api/v1/lineage", json=evenement, timeout=30).raise_for_status()
    for nom in jeux:
        fiche = catalogue["tables"][nom]
        etiquettes = [fiche["couche"]] + (["donnee_personnelle"] if fiche["sensibilite"].startswith("personnel") else [])
        for e in etiquettes:
            session.post(f"{url}/api/v1/namespaces/{ESPACE}/datasets/{nom}/tags/{e}", timeout=30).raise_for_status()
    print(f"{len(jeux)} tables et {len(catalogue['traitements'])} traitements publiés")


def joignable(url: str) -> bool:
    try:
        return requests.get(f"{url}/api/v1/namespaces", timeout=5).ok
    except requests.RequestException:
        return False


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--verifier", action="store_true")
    verifier = p.parse_args().verifier
    url = os.getenv("MARQUEZ_URL", "http://marquez:5000")
    if not verifier and not joignable(url):
        print("Marquez n'est pas démarré : catalogue non publié. Pour le démarrer : docker compose --profile gouvernance up -d")
        return
    catalogue = json.loads((RACINE / "config/catalogue.json").read_text(encoding="utf-8"))
    champs = json.loads((RACINE / "config/champs.json").read_text(encoding="utf-8"))
    spark = creer_spark("catalogue")
    jeux, oublis = decrire(spark, Tables(), catalogue, champs)
    spark.stop()
    if oublis:
        raise SystemExit("Colonnes sans description dans config/champs.json : " + ", ".join(oublis))
    if verifier:
        print("Toutes les colonnes sont décrites.")
    else:
        publier(url, catalogue, jeux)


if __name__ == "__main__":
    main()
