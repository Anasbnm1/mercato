"""Reconciliation : republier ce qui manque, depuis la source de verite.

Pourquoi ce script existe
-------------------------
La couche bronze a ete concue comme le reflet immuable de la boutique. En
production, sur S3, elle est durable. En local, l'emulateur S3 utilise ici
(LocalStack, edition communautaire) garde son etat en memoire : un
`docker compose down` efface bronze.

Ce detail d'environnement a produit une vraie perte, documentee dans
docs/incidents.md : des evenements ecrits en bronze mais pas encore
charges dans l'entrepot ont disparu a l'arret, pendant que le consumer,
lui, avait deja valide sa position dans Kafka. Plus personne n'allait les
relire.

La lecon n'est pas "LocalStack est limite". Elle est : un etage
intermediaire peut toujours etre perdu, donc la chaine doit savoir se
reconstruire depuis la seule chose qui ne ment pas - la table `outbox`
de la boutique, qui conserve l'integralite des changements.

Comment
-------
On compare les `event_id` presents dans l'entrepot a ceux de l'outbox, et
on republie les manquants dans Kafka. Rien de special n'est fait ensuite :
ils repassent par le consumer, bronze, puis le DAG, exactement comme les
autres. Un chemin de rattrapage qui emprunte le chemin normal est un
chemin qu'on teste tous les jours sans y penser.

Usage :
    python reconcile.py             constate et republie
    python reconcile.py --dry-run   constate seulement
"""

from __future__ import annotations

import argparse
import os
import sys

import duckdb
import psycopg2
from alert import notifier
from confluent_kafka import Producer
from psycopg2.extras import RealDictCursor

# Le format des messages est defini une seule fois, dans le publisher.
# La premiere version de ce script le reecrivait a l'identique - et a
# oublie un champ, ce qui a fait tomber le consumer en boucle. Un contrat
# de message recopie est un contrat qui divergera.
sys.path.insert(0, os.environ.get("INGESTION_PATH", "/opt/airflow/ingestion"))
from publisher import to_message  # noqa: E402

WAREHOUSE = os.environ.get("WAREHOUSE_PATH", "/data/warehouse/mercato.duckdb")
SHOP_DSN = os.environ.get("SHOP_DSN", "host=postgres dbname=shop user=mercato password=mercato")
TOPIC = os.environ.get("TOPIC", "mercato.changes")
# Au-dela, on ne republie pas en silence : une perte massive est un
# incident a regarder, pas a rattraper automatiquement.
PLAFOND = int(os.environ.get("RECONCILE_MAX", "200000"))


def manquants(boutique, entrepot) -> list[int]:
    """Les event_id presents dans l'outbox et absents de l'entrepot.

    On s'arrete au dernier evenement que l'entrepot connait : au-dela, ce
    ne sont pas des pertes, seulement des evenements encore en route.
    """
    plafond_connu = entrepot.execute(
        "SELECT coalesce(max(event_id), 0) FROM raw_events"
    ).fetchone()[0]

    with boutique.cursor() as curseur:
        curseur.execute(
            "SELECT event_id FROM outbox WHERE event_id <= %s ORDER BY event_id",
            (plafond_connu,),
        )
        attendus = {ligne[0] for ligne in curseur.fetchall()}

    presents = {
        ligne[0]
        for ligne in entrepot.execute(
            "SELECT event_id FROM raw_events WHERE event_id <= ?", (plafond_connu,)
        ).fetchall()
    }
    return sorted(attendus - presents)


def republier(boutique, producteur, ids: list[int]) -> int:
    """Renvoie les evenements manquants dans Kafka, par lots."""
    envoyes = 0
    echecs: list[str] = []

    def accuse(erreur, _message):
        if erreur is not None:
            echecs.append(str(erreur))

    with boutique.cursor(cursor_factory=RealDictCursor) as curseur:
        for debut in range(0, len(ids), 500):
            lot = ids[debut : debut + 500]
            curseur.execute(
                """
                SELECT event_id, source_table, op, pk, before, after, changed_at, tx_id
                FROM outbox WHERE event_id = ANY(%s) ORDER BY event_id
                """,
                (lot,),
            )
            for ligne in curseur.fetchall():
                cle, valeur = to_message(ligne)
                producteur.produce(TOPIC, key=cle, value=valeur, callback=accuse)

            restants = producteur.flush(timeout=60)
            if restants or echecs:
                raise RuntimeError(
                    f"republication incomplete : {restants} en attente, " f"{len(echecs)} erreurs"
                )
            envoyes += len(lot)
            print(f"  {envoyes}/{len(ids)} republies", flush=True)

    return envoyes


def principal() -> int:
    analyseur = argparse.ArgumentParser(description=__doc__)
    analyseur.add_argument("--dry-run", action="store_true", help="constate sans republier")
    options = analyseur.parse_args()

    boutique = psycopg2.connect(SHOP_DSN)
    entrepot = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        trous = manquants(boutique, entrepot)
    finally:
        entrepot.close()

    if not trous:
        print("aucun evenement manquant : entrepot et boutique concordent")
        boutique.close()
        return 0

    print(f"{len(trous)} evenements manquants dans l'entrepot")
    print(f"  du plus ancien {trous[0]} au plus recent {trous[-1]}")

    notifier(
        "critique",
        "evenements manquants dans l'entrepot",
        {
            "manquants": len(trous),
            "premier": trous[0],
            "dernier": trous[-1],
            "action": "republication" if not options.dry_run else "constat seul",
        },
    )

    if options.dry_run:
        boutique.close()
        return 1

    if len(trous) > PLAFOND:
        print(f"plus de {PLAFOND} evenements manquants : republication refusee.", file=sys.stderr)
        print("Une perte de cette ampleur se regarde avant de se rattraper.", file=sys.stderr)
        boutique.close()
        return 2

    producteur = Producer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            "client.id": "mercato-reconcile",
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "snappy",
        }
    )
    envoyes = republier(boutique, producteur, trous)
    boutique.close()

    print(f"{envoyes} evenements republies.")
    print(
        "Ils repassent par le consumer et le DAG : relancer le controle "
        "du contrat apres le prochain chargement."
    )
    return 0


if __name__ == "__main__":
    sys.exit(principal())
