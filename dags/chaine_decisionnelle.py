"""La chaîne complète, chaque nuit à 2 h (heure de New York).

ingestion (Kafka -> Bronze -> contrôle -> Silver -> Gold) -> porte_qualite -> referentiels -> cube
                                                                               referentiels -> variables -> entrainement -> prevision
                                                                               -> catalogue -> conservation

Si le flux continu tourne, l'étape « ingestion » le laisse faire. La porte qualité arrête tout si un lot est KO.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PYTHON = "/opt/plateforme/python/bin/python /opt/plateforme/src/"


def etape(nom: str, commande: str, minutes: int = 30, **options) -> BashOperator:
    return BashOperator(task_id=nom, bash_command=PYTHON + commande, execution_timeout=timedelta(minutes=minutes), **options)


@dag(
    dag_id="chaine_decisionnelle",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,   # un seul Spark à la fois : la mémoire est limitée
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["decisionnel"],
    doc_md=__doc__,
)
def chaine_decisionnelle():
    ingestion = etape("ingestion", "flux.py --mode rattrapage", minutes=180)
    porte = etape("porte_qualite", "porte_qualite.py --depuis '{{ dag_run.start_date.isoformat() }}'", retries=0)
    referentiels = etape("referentiels", "referentiels.py")
    cube = etape("cube", "cube.py")
    variables = etape("variables", "modele.py variables")
    entrainement = etape("entrainement", "modele.py entrainer", minutes=120)
    prevision = etape("prevision", "modele.py prevoir")
    catalogue = etape("catalogue", "catalogue.py")
    conservation = etape("conservation", "rgpd.py conserver")

    ingestion >> porte >> referentiels >> [cube, variables]
    variables >> entrainement >> prevision
    [cube, prevision] >> catalogue >> conservation


chaine_decisionnelle()
