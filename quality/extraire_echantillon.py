"""Regenere l'echantillon fige qui sert d'entree a l'integration continue.

Pourquoi un script plutot qu'un fichier fige une fois pour toutes
-----------------------------------------------------------------
L'echantillon vieillit : le jour ou un modele gagne une colonne, ou ou le
schema de la boutique change, il faut le refaire. S'il n'existe que sous
forme de CSV, personne ne sait comment il a ete produit, et au premier
changement quelqu'un le bricole a la main.

La regle de selection est ici, commentee, et rejouable : `make echantillon`.

Ce que l'echantillon doit garantir
----------------------------------
1. Des transactions ENTIERES. Un echantillon coupe au milieu d'une
   commande ferait echouer les tests de coherence pour une raison qui
   n'est pas un defaut du code.
2. De la coherence referentielle. On part des commandes deja resolues par
   la chaine - celles qui ont trouve une version de client valide - plutot
   que d'esperer que la selection tombe juste.
3. De l'historisation. Les clients retenus arrivent avec TOUTES leurs
   versions, sinon le modele SCD2 n'aurait rien a historiser et le test le
   plus interessant du projet ne testerait rien.
4. De la petitesse. 120 commandes suffisent a exercer les 13 modeles ; le
   fichier fait quelques centaines de kilo-octets et la CI tourne en
   trente secondes.
"""

from __future__ import annotations

import os
import sys

import duckdb

WAREHOUSE = os.environ.get("WAREHOUSE_PATH", "/data/warehouse/mercato.duckdb")
SORTIE = os.environ.get("FIXTURE_PATH", "/opt/airflow/dbt/seeds/raw_events_fixture.csv")
COMMANDES = int(os.environ.get("FIXTURE_ORDERS", "120"))

COLONNES = (
    "event_id, source_table, op, pk, before, after, "
    "changed_at, tx_id, published_at, ingested_at, loaded_at"
)


def principal() -> int:
    entrepot = duckdb.connect(WAREHOUSE, read_only=True)

    # On ne retient que les evenements produits depuis que le generateur
    # groupe ses ecritures en transactions : avant, une commande arrivait
    # en dix transactions separees et l'echantillon n'aurait rien prouve.
    entrepot.execute("""
        CREATE OR REPLACE TEMP VIEW base AS
        SELECT * FROM raw_events WHERE tx_id >= (
            SELECT min(tx_id) FROM raw_events
            WHERE tx_id IN (
                SELECT tx_id FROM raw_events GROUP BY tx_id HAVING count(*) >= 8
            )
        )
    """)

    # Point de depart : des commandes que la chaine a su resoudre
    # entierement. Coherent par construction, pas par chance.
    entrepot.execute(f"""
        CREATE OR REPLACE TEMP VIEW cmd AS
        SELECT cast(o.order_id as varchar) AS order_id, o.customer_id
        FROM fct_orders o
        WHERE o.customer_version_key IS NOT NULL
          AND cast(o.order_id as varchar) IN (
              SELECT pk FROM base WHERE source_table = 'orders' AND op = 'c')
        ORDER BY o.ordered_at
        LIMIT {COMMANDES}
    """)

    retenues = entrepot.execute("SELECT count(*) FROM cmd").fetchone()[0]
    if retenues < COMMANDES:
        print(
            f"seulement {retenues} commandes exploitables sur {COMMANDES} demandees ; "
            "laisser tourner la chaine plus longtemps",
            file=sys.stderr,
        )
        return 1

    entrepot.execute(f"""
        CREATE OR REPLACE TEMP VIEW echantillon AS
        -- les commandes retenues, dans tous leurs etats
        SELECT {COLONNES} FROM raw_events
        WHERE source_table = 'orders' AND pk IN (SELECT order_id FROM cmd)
        UNION ALL
        -- leurs lignes, suppressions comprises
        SELECT {COLONNES} FROM raw_events
        WHERE source_table = 'order_items'
          AND coalesce(json_extract_string(after, '$.order_id'),
                       json_extract_string(before, '$.order_id'))
              IN (SELECT order_id FROM cmd)
        UNION ALL
        -- les clients concernes, avec TOUTE leur histoire
        SELECT {COLONNES} FROM raw_events
        WHERE source_table = 'customers'
          AND pk IN (SELECT cast(customer_id as varchar) FROM cmd)
        UNION ALL
        -- le catalogue, reduit aux deux derniers etats de chaque produit
        SELECT {COLONNES} FROM (
            SELECT *, row_number() OVER (PARTITION BY pk ORDER BY event_id DESC) AS rang
            FROM base WHERE source_table = 'products'
        ) WHERE rang <= 2
    """)

    lignes = entrepot.execute("SELECT count(*) FROM echantillon").fetchone()[0]
    repartition = entrepot.execute(
        "SELECT source_table, count(*) FROM echantillon GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()

    entrepot.execute(
        f"COPY (SELECT {COLONNES} FROM echantillon ORDER BY event_id) "
        f"TO '{SORTIE}' (HEADER, DELIMITER ',')"
    )
    entrepot.close()

    print(f"{retenues} commandes, {lignes} evenements ecrits dans {SORTIE}")
    for table, nombre in repartition:
        print(f"  {table:<13} {nombre}")
    print("\nRelancer `make ci` pour verifier que l'echantillon tient.")
    return 0


if __name__ == "__main__":
    sys.exit(principal())
