# Prévision en temps réel de la demande de taxis par quartier

Plateforme décisionnelle complète sur les taxis de New York : elle reçoit les courses en flux, contrôle leur qualité,
calcule la demande par quartier, prévoit l'heure suivante et indique où envoyer les chauffeurs.

![Schéma d'architecture](docs/architecture.png)

Architecture **Kappa** : l'historique et le temps réel passent par Kafka et par le même programme, `src/flux.py`.
Le stockage est un lakehouse **Delta Lake** en trois couches (Bronze, Silver, Gold).

## 1. Ce qu'il faut

- Docker Desktop, avec **au moins 5 Go de mémoire** et **25 Go de disque libre**.
- Python 3, pour deux petits scripts sans aucune bibliothèque à installer.

Sur un PC de 8 Go, Docker ne prend que la moitié de la mémoire. Pour lui en donner plus, créer le fichier
`C:\Users\<nom>\.wslconfig`, puis lancer `wsl --shutdown` et redémarrer Docker Desktop :

```
[wsl2]
memory=5GB
swap=6GB
```

## 2. Démarrer (PowerShell, dans ce dossier)

```powershell
python scripts/creer_env.py                       # mots de passe au hasard, dans .env
python scripts/telecharger_donnees.py 2024-01 2024-02
docker compose up -d --build                      # premier démarrage : long, il télécharge les images
docker compose ps
```

Envoyer janvier 2024 dans Kafka, puis lancer la chaîne :

```powershell
docker compose exec airflow /opt/plateforme/python/bin/python /opt/plateforme/scripts/rejouer_courses.py --mois 2024-01
docker compose exec airflow airflow dags trigger chaine_decisionnelle
```

Suivre l'avancement sur http://localhost:8090. Ensuite, la chaîne se lance seule chaque nuit à 2 h (heure de New York).

| Page | Adresse | Groupe à démarrer | Identifiant |
|---|---|---|---|
| Airflow | http://localhost:8090 | (socle) | aucun |
| Superset, tableau de bord métier | http://localhost:8088/superset/dashboard/urbanflow/ | `restitution` | `admin`, `SUPERSET_ADMIN_PASSWORD` |
| Grafana, suivi en temps réel | http://localhost:3001/d/urbanflow-flux | `restitution` | `admin`, `GRAFANA_PASSWORD` |
| Marquez, catalogue | http://localhost:3002 | `gouvernance` | aucun |
| MLflow, modèles | http://localhost:5001 | `gouvernance` | aucun |

Les mots de passe sont dans `.env`. Un groupe se démarre et s'arrête ainsi :

```powershell
docker compose --profile restitution up -d
docker compose --profile gouvernance stop marquez marquez-web mlflow
```

Le catalogue se remplit quand la chaîne passe pendant que Marquez est démarré, ou à la main :
`docker compose exec airflow /opt/plateforme/python/bin/python /opt/plateforme/src/catalogue.py`

## 3. Démonstrations

Pour raccourcir les commandes dans PowerShell :

```powershell
function plateforme { docker compose exec airflow /opt/plateforme/python/bin/python @args }
```

**Temps réel.** Le flux continu traite chaque lot dès son arrivée ; à chaque nouvelle heure terminée, il refait la prévision.
Il faut avoir lancé la chaîne une fois, pour avoir un modèle. Airflow est arrêté pendant la démonstration, pour libérer la mémoire.

```powershell
docker compose stop airflow
docker compose --profile flux --profile restitution up -d flux chauffeurs superset grafana
docker compose exec flux /opt/plateforme/python/bin/python /opt/plateforme/scripts/rejouer_courses.py --mois 2024-02 --vitesse 120 --max 60000
```

`--vitesse 120` envoie 2 minutes de courses par seconde. Dans une autre fenêtre : `docker compose logs -f flux`.
Pour finir : `docker compose stop flux chauffeurs`, puis `docker compose start airflow`.

**Qualité.** Des messages abîmés exprès : Great Expectations met le lot KO, les mauvaises lignes vont en quarantaine,
et la porte qualité d'Airflow arrête la chaîne avant l'entraînement.

```powershell
plateforme /opt/plateforme/scripts/rejouer_courses.py --mois 2024-02 --max 5000 --abimer 0.2
docker compose exec airflow airflow dags trigger chaine_decisionnelle
```

**Rejeu Kappa.** La logique change (découpage par arrondissement au lieu des zones) : on relit Kafka depuis le début.
Les deux versions coexistent, et leurs totaux doivent être égaux.

```powershell
plateforme /opt/plateforme/src/flux.py --version v2
plateforme /opt/plateforme/scripts/comparer_versions.py
```

Pour refaire un rejeu, ajouter `--recommencer`. Pour une nouvelle logique, modifier `config/logiques.json` et `secteur()` dans `src/flux.py`.

**Cube.** `plateforme /opt/plateforme/src/cube.py --montrer`

**Droit à l'effacement.** Supprimer d'abord le chauffeur dans l'application, arrêter le flux continu, puis :
`plateforme /opt/plateforme/src/rgpd.py effacer 42`

## 4. Tests

```powershell
docker compose exec airflow bash -c "cd /tmp && LAKE=/tmp/lake /opt/plateforme/python/bin/python -m pytest -q -p no:cacheprovider /opt/plateforme/tests"
```

## 5. Arrêter

`docker compose --profile flux --profile restitution --profile gouvernance stop` garde les données.
La commande `down -v` efface tout, y compris le lakehouse.

## Fichiers

| Fichier | Rôle |
|---|---|
| `src/flux.py` | Le chemin unique Kafka → Bronze → contrôle → Silver → Gold, et le rejeu |
| `src/qualite.py`, `regles/courses.json` | Contrôle Great Expectations et tri des lignes ; on ajoute une règle sans toucher au code |
| `src/referentiels.py` | Zones, météo, calendrier |
| `src/cube.py` | Cube Spark SQL |
| `src/modele.py` | Variables, entraînement, évaluation, prévision |
| `src/catalogue.py`, `config/catalogue.json`, `config/champs.json` | Catalogue et lignage dans Marquez |
| `src/rgpd.py` | Durées de conservation et droit à l'effacement |
| `src/porte_qualite.py` | Arrête la chaîne si un lot est KO |
| `dags/chaine_decisionnelle.py` | La chaîne Airflow |
| `scripts/` | Données, envoi des courses, simulateur de chauffeurs, comparaison des versions |
| `docker/postgres/` | Tables, vues et rôles |
| `superset/`, `grafana/` | Tableaux de bord, créés automatiquement |

## Limites connues

- Un seul nœud Spark et un seul broker Kafka : suffisant pour une démonstration, pas pour une production.
- Les chauffeurs sont fictifs. Les courses sont réelles, mais rejouées depuis des fichiers : ce ne sont pas celles d'aujourd'hui.
- Un rejeu ne remonte pas plus loin que la conservation de Kafka (30 jours, `KAFKA_CONSERVATION_MS`).
- Le lakehouse est un volume Docker. Le remplacer par un stockage S3 demande de changer `LAKE` et d'ajouter le connecteur Hadoop.

## Résultats obtenus

Départ de zéro avec janvier, février et mars 2024 :

| Mesure | Valeur |
|---|---|
| Courses reçues | 9 554 778, en 20 lots, tous OK |
| Acceptées, en quarantaine, doublons | 9 437 175, 117 601 (1,23 %), 2 |
| Erreur moyenne du modèle sur la période de test | 3,39 courses par zone et par heure |
| Erreur de la référence (même heure, une semaine avant) | 3,85 |
| Rejeu avec une autre logique (`v2`) | mêmes totaux, 0 différence sur 2 183 heures |
| Délai en temps réel, de l'arrivée à l'affichage | environ 16 s |

![Tableau de bord métier](docs/captures/superset.png)

![Suivi en temps réel](docs/captures/grafana.png)

Les données viennent de la [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) et de la NOAA.
