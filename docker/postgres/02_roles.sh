#!/bin/bash
# Un rôle par usage, avec le strict nécessaire. Les mots de passe viennent de .env.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<EOSQL
CREATE ROLE debezium LOGIN REPLICATION PASSWORD '$DEBEZIUM_PASSWORD';
GRANT USAGE ON SCHEMA ops TO debezium;
GRANT SELECT (chauffeur_id, statut, zone_id, modifie_le) ON ops.chauffeurs TO debezium;

-- L'application de taxis, imitée par le simulateur
CREATE ROLE application LOGIN PASSWORD '$APPLICATION_PASSWORD';
GRANT USAGE ON SCHEMA ops TO application;
GRANT SELECT, INSERT, UPDATE, DELETE ON ops.chauffeurs TO application;

-- Spark écrit les résultats, sans aucun accès aux noms et téléphones
CREATE ROLE pipeline LOGIN PASSWORD '$PIPELINE_PASSWORD';
GRANT USAGE ON SCHEMA serving, suivi TO pipeline;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving, suivi TO pipeline;

-- Superset et Grafana lisent seulement ; pas d'accès à l'état individuel des chauffeurs
CREATE ROLE lecteur LOGIN PASSWORD '$LECTEUR_PASSWORD';
GRANT USAGE ON SCHEMA serving, suivi TO lecteur;
GRANT SELECT ON ALL TABLES IN SCHEMA serving, suivi TO lecteur;
REVOKE ALL ON serving.chauffeurs FROM lecteur;

CREATE ROLE marquez LOGIN PASSWORD '$MARQUEZ_PASSWORD';
CREATE DATABASE marquez OWNER marquez;
EOSQL
