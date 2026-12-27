#!/bin/bash
# Prépare Superset, crée ou met à jour le tableau de bord, puis lance le serveur.
set -euo pipefail
superset db upgrade
superset fab create-admin --username admin --firstname Equipe --lastname UrbanFlow --email admin@urbanflow.local \
  --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
python /app/tableau/creer_tableau.py
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --worker-class gthread --threads 8 --timeout 120 "superset.app:create_app()"
