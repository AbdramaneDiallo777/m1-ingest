"""Fiabilité TP4 : écriture des alertes d'échec dans data/alertes.log."""
import os
from datetime import datetime, timezone


def chemin_alertes() -> str:
    """ALERTES_LOG si défini, sinon /opt/airflow/data/alertes.log sous
    Airflow, sinon data/alertes.log en local."""
    if os.environ.get("ALERTES_LOG"):
        return os.environ["ALERTES_LOG"]
    if os.path.isdir("/opt/airflow/data"):
        return "/opt/airflow/data/alertes.log"
    return os.path.join("data", "alertes.log")


def ecrire_alerte(context: dict, chemin: str | None = None) -> str:
    """on_failure_callback Airflow : une ligne horodatée par échec de tâche.

    Contient DAG, tâche, run, numéro d'essai et exception, comme demandé
    au TP4. Ne lève jamais : un callback qui échoue masquerait la panne.
    """
    ti = context.get("task_instance")
    ligne = (
        f"{datetime.now(timezone.utc).isoformat()} "
        f"dag={context.get('dag', getattr(ti, 'dag_id', '?'))} "
        f"tache={getattr(ti, 'task_id', '?')} "
        f"run={context.get('run_id', getattr(ti, 'run_id', '?'))} "
        f"essai={getattr(ti, 'try_number', '?')} "
        f"exception={context.get('exception')!r}\n"
    )
    chemin = chemin or chemin_alertes()
    try:
        os.makedirs(os.path.dirname(os.path.abspath(chemin)), exist_ok=True)
        with open(chemin, "a", encoding="utf-8") as f:
            f.write(ligne)
    except OSError:
        pass
    return ligne
