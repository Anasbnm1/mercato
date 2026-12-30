"""Mercato - publisher : table outbox -> Kafka.

Lit la table `outbox` dans l'ordre des event_id et publie chaque changement
dans Kafka. C'est le seul composant autorise a lire la boutique.

Garantie choisie : AU MOINS UNE FOIS (at-least-once).

    On publie d'abord, on avance la position ensuite. Si le processus meurt
    entre les deux, les memes evenements seront republies au redemarrage.
    Donc : jamais de perte, mais des doublons possibles.

Pourquoi ce choix plutot que l'exactement-une-fois : garantir l'unicite au
transport couterait une transaction distribuee entre Postgres et Kafka,
pour un benefice nul ici. Chaque message porte son `event_id`, qui est
unique et croissant : le dedoublonnage se fait en aval, une fois, au moment
de la modelisation. C'est le compromis standard - on rend le traitement
idempotent plutot que le transport parfait.
"""

from __future__ import annotations

import json
import os
import signal
import time
from datetime import UTC, datetime

import psycopg2
import psycopg2.extras
from confluent_kafka import Producer

CONSUMER_NAME = "kafka-publisher"
RUNNING = True


def stop(signum, frame):  # noqa: ARG001
    global RUNNING
    RUNNING = False
    print("arret demande, on termine le lot en cours...", flush=True)


def connect_postgres():
    last_error = None
    for attempt in range(30):
        try:
            conn = psycopg2.connect(
                host=os.environ.get("PGHOST", "localhost"),
                port=os.environ.get("PGPORT", "5432"),
                user=os.environ.get("PGUSER", "mercato"),
                password=os.environ.get("PGPASSWORD", "mercato"),
                dbname=os.environ.get("PGDATABASE", "shop"),
            )
            return conn
        except psycopg2.OperationalError as exc:
            last_error = exc
            print(f"postgres pas pret ({attempt + 1}/30)...", flush=True)
            time.sleep(2)
    raise RuntimeError(f"connexion postgres impossible : {last_error}")


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            "client.id": "mercato-publisher",
            # Le producteur idempotent evite les doublons dus aux reessais
            # internes de Kafka. Il ne protege pas contre une republication
            # apres redemarrage du publisher : ca, c'est le role de l'event_id.
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "snappy",
            "linger.ms": 50,
        }
    )


def read_offset(cur) -> int:
    cur.execute(
        "SELECT last_event_id FROM outbox_offset WHERE consumer = %s",
        (CONSUMER_NAME,),
    )
    row = cur.fetchone()
    # Le curseur est un RealDictCursor : on adresse par nom, pas par position.
    return row["last_event_id"] if row else 0


def fetch_batch(cur, after_id: int, size: int) -> list[dict]:
    cur.execute(
        "SELECT event_id, source_table, op, pk, before, after, changed_at, tx_id "
        "FROM outbox WHERE event_id > %s ORDER BY event_id LIMIT %s",
        (after_id, size),
    )
    return cur.fetchall()


def to_message(row: dict) -> tuple[str, bytes]:
    """Fabrique la cle et la valeur du message.

    La cle est `table:pk`. C'est le choix structurant de cette etape :
    tous les changements d'une meme entite tombent dans la meme partition,
    donc ils arrivent en aval dans l'ordre ou ils se sont produits.

    Sans cette cle, une commande pourrait etre vue `shipped` avant d'etre
    vue `paid`, et l'etat final dependrait du hasard.
    """
    key = f"{row['source_table']}:{row['pk']}"
    value = {
        "event_id": row["event_id"],
        "source_table": row["source_table"],
        "op": row["op"],
        "pk": row["pk"],
        "before": row["before"],
        "after": row["after"],
        "changed_at": row["changed_at"].astimezone(UTC).isoformat(),
        # La transaction d'origine voyage avec l'evenement : c'est elle qui
        # permet, en aval, de ne transformer que des transactions completes.
        "tx_id": row["tx_id"],
        "published_at": datetime.now(UTC).isoformat(),
    }
    return key, json.dumps(value, default=str).encode("utf-8")


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    topic = os.environ.get("TOPIC", "mercato.changes")
    batch_size = int(os.environ.get("BATCH_SIZE", "500"))
    poll_interval = float(os.environ.get("POLL_INTERVAL", "1.0"))

    conn = connect_postgres()
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    producer = build_producer()

    offset = read_offset(cur)
    print(f"publisher demarre, reprise a l'event_id {offset}", flush=True)

    published = 0
    failures: list[str] = []

    def on_delivery(err, msg):  # noqa: ARG001
        if err is not None:
            failures.append(str(err))

    while RUNNING:
        rows = fetch_batch(cur, offset, batch_size)
        if not rows:
            time.sleep(poll_interval)
            continue

        failures.clear()
        for row in rows:
            key, value = to_message(row)
            producer.produce(topic, key=key, value=value, callback=on_delivery)

        # flush() bloque jusqu'a ce que Kafka ait accuse reception de TOUT.
        # Tant qu'il n'a pas rendu la main, on ne touche pas a la position.
        remaining = producer.flush(timeout=30)
        if remaining > 0 or failures:
            print(
                f"publication incomplete ({remaining} en attente, "
                f"{len(failures)} erreurs) - position inchangee, "
                f"le lot sera rejoue",
                flush=True,
            )
            time.sleep(2)
            continue

        last_id = rows[-1]["event_id"]
        cur.execute(
            "UPDATE outbox_offset SET last_event_id = %s, updated_at = now() "
            "WHERE consumer = %s",
            (last_id, CONSUMER_NAME),
        )
        offset = last_id
        published += len(rows)
        print(
            f"{len(rows)} evenements publies (total {published}), " f"position = {offset}",
            flush=True,
        )

    producer.flush(timeout=10)
    cur.close()
    conn.close()
    print(f"arret propre, {published} evenements publies, position {offset}", flush=True)


if __name__ == "__main__":
    main()
