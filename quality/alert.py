"""Emission des alertes.

Un seul endroit sait COMMENT une alerte sort du systeme. Le reste du code
dit seulement QUOI signaler. Le jour ou l'on branche Slack, PagerDuty ou
un courriel, rien d'autre ne bouge.

Etat actuel, assume : l'alerte part vers deux destinations.

  - le journal `/data/alerts.log`, horodate, qui garde l'historique
  - un webhook HTTP, si ALERT_WEBHOOK_URL est defini

En developpement la variable n'est pas definie et seul le journal est
ecrit. Voir docs/decisions.md : brancher un vrai service de notification
sur un projet local aurait ete de la figuration, mais laisser le point
d'extension coute trois lignes.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

JOURNAL = Path(os.environ.get("ALERT_LOG", "/data/alerts.log"))
WEBHOOK = os.environ.get("ALERT_WEBHOOK_URL")


def notifier(severite: str, titre: str, details: dict) -> None:
    """Signale un probleme. N'echoue jamais : une alerte qui fait tomber
    le processus qu'elle surveille aggrave la panne au lieu de la dire."""
    horodatage = datetime.now(UTC).isoformat(timespec="seconds")
    ligne = f"{horodatage} [{severite.upper()}] {titre} :: {json.dumps(details, default=str)}"

    # Sur stderr : la sortie standard peut etre du JSON destine a un
    # tableau de bord, et une alerte ne doit pas la rendre illisible.
    print(f"ALERTE {ligne}", file=sys.stderr)

    try:
        JOURNAL.parent.mkdir(parents=True, exist_ok=True)
        with JOURNAL.open("a", encoding="utf-8") as fichier:
            fichier.write(ligne + "\n")
    except OSError as erreur:
        print(f"journal d'alerte inaccessible : {erreur}")

    if not WEBHOOK:
        return

    charge = json.dumps(
        {"severite": severite, "titre": titre, "details": details, "a": horodatage},
        default=str,
    ).encode("utf-8")
    requete = urllib.request.Request(
        WEBHOOK, data=charge, headers={"Content-Type": "application/json"}
    )
    try:
        urllib.request.urlopen(requete, timeout=5).close()
    except (urllib.error.URLError, OSError) as erreur:
        print(f"webhook injoignable : {erreur}")
