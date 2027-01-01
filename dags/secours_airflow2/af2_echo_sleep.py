"""DAG de secours préparé par Vigie, pour Airflow. Ne pas modifier : le code est dans af2_echo_sleep.py.secours.

Ce DAG n'apparaît dans Airflow que pendant une bascule : Vigie le demande dans la
variable vigie_secours__airflow2, puis l'efface au retour.
"""
import json as _json
import os as _os
import sys as _sys

_VIGIE_DAGS = ["af2_echo_sleep"]


def _vigie_actif():
    try:
        from airflow.sdk import Variable
        valeur = Variable.get("vigie_secours__airflow2", default=None)
    except ImportError:  # Airflow 2
        from airflow.models import Variable
        valeur = Variable.get("vigie_secours__airflow2", default_var=None)
    try:
        actifs = _json.loads(valeur or "[]")
    except ValueError:
        return False
    return isinstance(actifs, list) and any(d in actifs for d in _VIGIE_DAGS)


def _vigie_en_pause(objets):
    """Un DAG qui apparaît attend toujours que Vigie le démarre."""
    try:
        from airflow.sdk import DAG
        from airflow.sdk.definitions._internal.contextmanager import DagContext
    except ImportError:  # Airflow 2
        from airflow.models.dag import DAG, DagContext
    for d in objets + [x[0] for x in DagContext.autoregistered_dags]:
        if isinstance(d, DAG):
            d.is_paused_upon_creation = True


if _vigie_actif():
    _vigie_ici = _os.path.dirname(_os.path.abspath(__file__))
    _sys.path.insert(0, _os.path.normpath(_os.path.join(_vigie_ici, "")))  # ses propres modules
    _vigie_code = _os.path.join(_vigie_ici, "af2_echo_sleep.py.secours")
    with open(_vigie_code, encoding="utf-8") as _f:
        exec(compile(_f.read(), _vigie_code, "exec", dont_inherit=True), globals())
    _vigie_en_pause(list(globals().values()))
