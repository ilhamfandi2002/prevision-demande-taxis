"""Crée le fichier .env avec des mots de passe tirés au hasard. Un fichier .env existant n'est jamais remplacé.

    python scripts/creer_env.py
"""
import secrets
from pathlib import Path

NOMS = ["POSTGRES_PASSWORD", "PIPELINE_PASSWORD", "APPLICATION_PASSWORD", "DEBEZIUM_PASSWORD", "LECTEUR_PASSWORD",
        "MARQUEZ_PASSWORD", "GRAFANA_PASSWORD", "SUPERSET_ADMIN_PASSWORD", "SUPERSET_SECRET_KEY", "SEL_PSEUDONYME"]

if __name__ == "__main__":
    fichier = Path(__file__).resolve().parent.parent / ".env"
    if fichier.exists():
        raise SystemExit(f"{fichier} existe déjà : rien n'est changé.")
    lignes = ["# Secrets de ce poste. Ne jamais envoyer ce fichier sur Git."]
    lignes += [f"{nom}={secrets.token_hex(24)}" for nom in NOMS]
    fichier.write_text("\n".join(lignes) + "\n", encoding="utf-8")
    print(f"{fichier} créé.")
