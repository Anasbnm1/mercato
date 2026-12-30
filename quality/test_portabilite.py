"""Verifie que les macros de portabilite produisent du SQL BigQuery valide.

Pourquoi ce test existe
-----------------------
Les modeles se developpent sur DuckDB. Le SQL destine a BigQuery n'est
donc jamais execute pendant le developpement : on ne decouvrirait une
faute de dialecte qu'au deploiement, c'est-a-dire au pire moment.

Ce test rend les variantes `bigquery__` des macros et les fait analyser
par un parseur de dialecte BigQuery. Il ne prouve pas que le resultat est
juste - il prouve qu'il est syntaxiquement du BigQuery, ce qui elimine la
famille d'erreurs la plus probable et la plus betement couteuse.

Il lit le vrai fichier de macros : rien n'est recopie ici, donc rien ne
peut diverger.

Usage : python test_portabilite.py
"""

from __future__ import annotations

import pathlib
import re
import sys

import sqlglot
from jinja2 import Environment

MACROS = pathlib.Path(__file__).resolve().parent.parent / "dbt" / "macros" / "portabilite.sql"

# Chaque macro propre au projet, avec des arguments d'exemple et le
# fragment de requete dans lequel l'inserer pour que l'analyse ait un sens.
CAS = [
    ("bigquery__json_champ", ("after", "city"), "select {rendu} as ville from t"),
    ("bigquery__mediane", ("latence_s",), "select {rendu} as m from t group by heure"),
    ("bigquery__centile", ("latence_s", 0.95), "select {rendu} as p95 from t group by heure"),
    ("bigquery__type_montant", (), "select cast(x as {rendu}) as montant from t"),
]


def charger_macros() -> Environment:
    """Rend le fichier de macros utilisable hors de dbt.

    Les enveloppes `adapter.dispatch` ne sont pas appelees ici : on cible
    directement les variantes `bigquery__`, qui sont du Jinja ordinaire.
    """
    source = MACROS.read_text(encoding="utf-8")
    # Les commentaires Jinja {# ... #} passent tels quels ; seules les
    # enveloppes utilisent `adapter`, qu'on ne touche pas.
    environnement = Environment()
    modele = environnement.from_string(source + "\n")
    modele.render()  # enregistre les macros dans le module
    return modele.module


def principal() -> int:
    module = charger_macros()
    echecs = []

    for nom, arguments, gabarit in CAS:
        macro = getattr(module, nom, None)
        if macro is None:
            echecs.append(f"{nom} : macro introuvable dans {MACROS.name}")
            continue

        rendu = str(macro(*arguments)).strip()
        requete = gabarit.format(rendu=rendu)

        try:
            sqlglot.parse_one(requete, dialect="bigquery")
        except Exception as erreur:  # noqa: BLE001
            echecs.append(f"{nom} : {erreur}\n    SQL : {requete}")
            continue

        print(f"  OK  {nom:<24} -> {rendu}")

    # Garde-fou : aucune fonction propre a DuckDB ne doit trainer dans une
    # variante BigQuery. C'est l'erreur de copier-coller typique.
    source = MACROS.read_text(encoding="utf-8")
    for bloc in re.findall(r"{% macro bigquery__.*?{% endmacro %}", source, re.S):
        for interdit in (
            "json_extract_string",
            "quantile_cont",
            "decimal(",
            "datediff(",
            "to_seconds(",
            "to_minutes(",
        ):
            if interdit in bloc:
                echecs.append(f"dialecte DuckDB dans une macro BigQuery : {interdit}")

    if echecs:
        print("\nECHEC :", file=sys.stderr)
        for echec in echecs:
            print(f"  - {echec}", file=sys.stderr)
        return 1

    print(f"\n{len(CAS)} macros rendues et analysees comme du BigQuery valide.")
    return 0


if __name__ == "__main__":
    sys.exit(principal())
