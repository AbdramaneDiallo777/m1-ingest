"""DAG TP4 : pipeline Vélib' quotidien, orchestré par Airflow.

Graphe : sensor Oracle -> extraire -> valider -> charger_staging
         -> branche (des données ?)
              oui -> transformer_integration -> construire_mart
              non -> rien_a_charger
         -> rapport

Aucune logique métier ici : chaque tâche importe une fonction de
ingest/ ou transform/ et l'appelle avec l'intervalle logique du run
(data_interval_start / end), jamais l'heure courante. XCom ne porte
que des chemins et des compteurs ; les données passent par un fichier
dans le dossier data/ et par le staging.

Configuration : Variable Airflow "velib_config" (JSON, ex.
{"url": "https://.../station_status.json"}) et Variable
"simulate_failure" (true/false, démo de panne). Identifiants Oracle
dans l'environnement du compose, jamais dans ce fichier ni dans Git.
"""
import os
from datetime import datetime, timedelta, timezone

try:  # Airflow 3
    from airflow.sdk import Variable, dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task
    from airflow.models import Variable

try:  # Airflow 3
    from airflow.providers.standard.sensors.python import PythonSensor
except ImportError:  # Airflow 2
    from airflow.sensors.python import PythonSensor

# Imports lourds (oracledb, requests) dans les tâches, pas au parse du DAG.

default_args = {
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
}


def _alerte(context):
    from ingest.fiabilite import ecrire_alerte

    ecrire_alerte(context)


default_args["on_failure_callback"] = _alerte


def _ping_oracle():
    from ingest import db

    return db.ping()


def _dossier_data() -> str:
    if os.environ.get("AIRFLOW_DATA_DIR"):
        return os.environ["AIRFLOW_DATA_DIR"]
    if os.path.isdir("/opt/airflow/data"):
        return "/opt/airflow/data"
    return "data"


def _config() -> dict:
    """Variable velib_config (JSON), lue à l'exécution, pas au parse."""
    try:
        return Variable.get("velib_config", deserialize_json=True) or {}
    except Exception:
        return {}


def _intervalle(data_interval_start, data_interval_end, logical_date=None, dag_run=None):
    """Intervalle logique du run ; repli sur la date logique si le
    déclenchement manuel n'en fournit pas (airflow dags trigger)."""
    from datetime import timedelta as _td

    debut = (data_interval_start or logical_date
             or getattr(dag_run, "run_after", None))
    fin = data_interval_end or (debut + _td(days=1) if debut else None)
    return debut, fin


@dag(
    dag_id="pipeline_velib",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "velib", "tp4"],
)
def pipeline_velib():
    oracle_disponible = PythonSensor(
        task_id="oracle_disponible",
        python_callable=_ping_oracle,
        mode="reschedule",
        poke_interval=30,
        timeout=600,
    )

    @task
    def extraire(data_interval_start=None, data_interval_end=None, logical_date=None, dag_run=None) -> dict:
        from ingest import velib

        velib.verifier_panne_simulee(
            Variable.get("simulate_failure", default="false"))
        debut, fin = _intervalle(data_interval_start, data_interval_end,
                                 logical_date, dag_run)
        chemin = os.path.join(
            _dossier_data(), f"velib_{debut:%Y-%m-%d}.json")
        return velib.extraire(debut, fin,
                              chemin, url=_config().get("url"))

    @task
    def valider(extraction: dict) -> dict:
        from ingest import velib

        return velib.valider(extraction["chemin"])

    @task
    def charger_staging(extraction: dict, data_interval_start=None, logical_date=None, dag_run=None) -> dict:
        from ingest import velib

        debut, _ = _intervalle(data_interval_start, None, logical_date, dag_run)
        run_id = f"airflow-{debut:%Y%m%d}"
        return velib.charger(extraction["chemin"], run_id,
                             url=_config().get("url"))

    @task.branch
    def branche(chargement: dict) -> str:
        return ("transformer_integration" if chargement["inserees"] > 0
                else "rien_a_charger")

    @task
    def transformer_integration(data_interval_start=None,
                                data_interval_end=None,
                                logical_date=None, dag_run=None) -> dict:
        from transform import velib as transform_velib

        debut, fin = _intervalle(data_interval_start, data_interval_end,
                                 logical_date, dag_run)
        return transform_velib.transformer_integration(debut, fin)

    @task
    def construire_mart(data_interval_start=None,
                        data_interval_end=None,
                        logical_date=None, dag_run=None) -> dict:
        from transform import velib as transform_velib

        debut, fin = _intervalle(data_interval_start, data_interval_end,
                                 logical_date, dag_run)
        return transform_velib.construire_mart(debut, fin)

    @task
    def rien_a_charger() -> dict:
        return {"inserees": 0}

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(chargement: dict, data_interval_start=None,
                data_interval_end=None, logical_date=None, dag_run=None) -> dict:
        from transform import velib as transform_velib

        debut, fin = _intervalle(data_interval_start, data_interval_end,
                                 logical_date, dag_run)
        return transform_velib.rapport(debut, fin, compteurs=chargement)

    extraction = extraire()
    validation = valider(extraction)
    chargement = charger_staging(extraction)
    choix = branche(chargement)
    integration = transformer_integration()
    mart = construire_mart()
    rien = rien_a_charger()
    bilan = rapport(chargement)

    oracle_disponible >> extraction >> validation >> chargement >> choix
    choix >> integration >> mart >> bilan
    choix >> rien >> bilan


pipeline_velib()
