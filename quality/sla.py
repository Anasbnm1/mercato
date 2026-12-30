"""Controle du contrat de service, de bout en bout.

Ce script est le seul endroit qui regarde les DEUX extremites de la chaine
a la fois : la boutique d'un cote, les tables servies aux analystes de
l'autre. Les tests dbt, eux, ne voient que l'entrepot - ils ne peuvent pas
savoir que la boutique a produit 10 000 evenements qui ne sont jamais
arrives.

Trois indicateurs, ceux publies dans le README :

  fraicheur   age de la donnee la plus recente servie      <= 30 min
  completude  absence de trous sous le dernier evenement
              connu de l'entrepot                          >= 99,5 %
  latence     mediane boutique -> entrepot                 pour information

Completude : ce que la mesure compte, et pourquoi
-------------------------------------------------
La premiere version comparait l'outbox entier a l'entrepot. Elle virait au
rouge en fonctionnement normal : le DAG ne tourne que toutes les dix
minutes, donc entre deux passages il manque legitimement jusqu'a dix
minutes d'evenements. L'indicateur confondait "perdu" et "pas encore
charge", et criait au loup trois fois par heure.

Un indicateur qui crie au loup est pire que pas d'indicateur : on cesse de
le lire. La correction separe les deux questions, qui n'ont pas la meme
gravite :

  "l'entrepot a-t-il des trous ?"       -> completude, mesuree sous le
                                            dernier event_id connu
  "l'entrepot est-il en retard ?"       -> fraicheur, mesuree en minutes

Un trou est une perte : rien ne le comblera tout seul. Un retard se
rattrape. Les confondre revient a traiter un incident et un embouteillage
de la meme facon.

Sortie : 0 si le contrat est tenu, 1 sinon. Airflow en fait une tache, et
une tache rouge est une alerte.

Usage :
    python sla.py            controle et code de sortie
    python sla.py --json     idem, en JSON pour un tableau de bord
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime

import duckdb
import psycopg2
from alert import notifier
from psycopg2.extras import RealDictCursor

WAREHOUSE = os.environ.get("WAREHOUSE_PATH", "/data/warehouse/mercato.duckdb")
SHOP_DSN = os.environ.get("SHOP_DSN", "host=postgres dbname=shop user=mercato password=mercato")

SEUIL_FRAICHEUR_MIN = float(os.environ.get("SLA_FRAICHEUR_MINUTES", "30"))
SEUIL_COMPLETUDE_PCT = float(os.environ.get("SLA_COMPLETUDE_PCT", "99.5"))


def mesurer() -> dict:
    """Interroge les deux extremites et calcule les trois indicateurs."""
    entrepot = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        # La borne : le dernier evenement que l'entrepot connait. Tout ce
        # qui est au-dela n'est pas perdu, seulement en route.
        borne, arrives = entrepot.execute(
            "SELECT coalesce(max(event_id), 0), count(*) FROM raw_events"
        ).fetchone()
        servi = entrepot.execute("SELECT max(last_changed_at) FROM fct_orders").fetchone()[0]
        latence = entrepot.execute(
            """
            SELECT round(median(
                       datediff('millisecond',
                                cast(changed_at as timestamp),
                                loaded_at) / 1000.0), 2)
            FROM raw_events
            WHERE loaded_at > current_timestamp - to_hours(1)
            """
        ).fetchone()[0]
    finally:
        entrepot.close()

    boutique = psycopg2.connect(SHOP_DSN)
    try:
        with boutique.cursor(cursor_factory=RealDictCursor) as curseur:
            curseur.execute(
                """
                SELECT count(*) FILTER (WHERE event_id <= %s) AS attendus,
                       count(*)                               AS total,
                       max(event_id)                          AS dernier_id
                FROM outbox
                """,
                (borne,),
            )
            source = curseur.fetchone()
    finally:
        boutique.close()

    attendus = source["attendus"] or 0
    completude = 100.0 * arrives / attendus if attendus else 100.0
    # Le retard, lui, se lit en evenements : informatif, jamais alarmant.
    en_route = (source["total"] or 0) - attendus

    maintenant = datetime.now(UTC)
    fraicheur = (maintenant - servi.replace(tzinfo=UTC)).total_seconds() / 60.0 if servi else None

    return {
        "mesure_a": maintenant.isoformat(timespec="seconds"),
        "evenements_boutique": attendus,
        "evenements_entrepot": arrives,
        "manquants": attendus - arrives,
        "en_route": en_route,
        "dernier_id_entrepot": borne,
        "dernier_id_boutique": source["dernier_id"],
        "completude_pct": round(completude, 3),
        "donnee_la_plus_recente": servi,
        "fraicheur_minutes": round(fraicheur, 1) if fraicheur is not None else None,
        "latence_mediane_s": latence,
    }


def juger(mesures: dict) -> list[str]:
    """Confronte les mesures aux seuils. Retourne la liste des ruptures."""
    ruptures = []

    fraicheur = mesures["fraicheur_minutes"]
    if fraicheur is None:
        ruptures.append("aucune donnee servie : fct_orders est vide")
    elif fraicheur > SEUIL_FRAICHEUR_MIN:
        ruptures.append(f"fraicheur {fraicheur} min > {SEUIL_FRAICHEUR_MIN} min promises")

    if mesures["completude_pct"] < SEUIL_COMPLETUDE_PCT:
        ruptures.append(
            f"completude {mesures['completude_pct']} % < "
            f"{SEUIL_COMPLETUDE_PCT} % promis "
            f"({mesures['manquants']} evenements perdus, "
            f"pas seulement en retard)"
        )

    return ruptures


def principal() -> int:
    analyseur = argparse.ArgumentParser(description=__doc__)
    analyseur.add_argument(
        "--json", action="store_true", help="sortie machine, pour un tableau de bord"
    )
    options = analyseur.parse_args()

    mesures = mesurer()
    ruptures = juger(mesures)

    if options.json:
        print(json.dumps({**mesures, "ruptures": ruptures}, default=str, indent=2))
    else:
        print("--- contrat de service ---------------------------------")
        print(
            f"  evenements attendus  : {mesures['evenements_boutique']} "
            f"(sous l'event_id {mesures['dernier_id_entrepot']})"
        )
        print(f"  evenements arrives   : {mesures['evenements_entrepot']}")
        print(f"  trous                : {mesures['manquants']}")
        print(
            f"  encore en route      : {mesures['en_route']} "
            f"(normal entre deux passages du DAG)"
        )
        print(
            f"  completude           : {mesures['completude_pct']} % "
            f"(seuil {SEUIL_COMPLETUDE_PCT} %)"
        )
        print(
            f"  fraicheur            : {mesures['fraicheur_minutes']} min "
            f"(seuil {SEUIL_FRAICHEUR_MIN} min)"
        )
        print(f"  latence mediane      : {mesures['latence_mediane_s']} s")
        print("--------------------------------------------------------")

    if ruptures:
        notifier("critique", "contrat de service rompu", {"ruptures": ruptures, "mesures": mesures})
        for rupture in ruptures:
            print(f"ROMPU : {rupture}", file=sys.stderr)
        return 1

    if not options.json:
        print("contrat tenu")
    return 0


if __name__ == "__main__":
    sys.exit(principal())
