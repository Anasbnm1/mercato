"""Mercato - consumer : Kafka -> Parquet (couche bronze).

Lit le topic des changements et les ecrit en Parquet, partitionnes par
table source et par jour, dans un stockage objet compatible S3 (MinIO en
local, S3 ou GCS en cloud - le meme code, trois variables d'environnement
qui changent). Cette couche est APPEND-ONLY : on n'y modifie
jamais rien, on ne fait qu'ajouter. C'est le filet de securite du projet -
tant qu'elle existe, tout le reste peut etre recalcule.

Reprise sur coupure
-------------------
La validation automatique des offsets est DESACTIVEE (`enable.auto.commit`
a False). L'ordre est strict :

    1. accumuler les messages en memoire
    2. ecrire le fichier Parquet sur disque
    3. seulement apres, valider l'offset aupres de Kafka

Si le processus meurt entre 1 et 2, Kafka renvoie les memes messages au
redemarrage : rien n'est perdu. S'il meurt entre 2 et 3, les memes messages
sont reecrits dans un nouveau fichier : il y a des doublons, mais chacun
porte son `event_id` et le dedoublonnage se fera a la modelisation.

L'inverse - valider avant d'ecrire - perdrait des donnees pour de bon.
C'est le genre de detail d'ordre qui ne se voit qu'une fois en production,
trop tard.
"""

from __future__ import annotations

import json
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

RUNNING = True

# Schema explicite plutot que deduit des donnees : un lot ou toutes les
# valeurs `before` seraient nulles produirait sinon un fichier au schema
# different des autres, et la lecture d'ensemble casserait.
# Les champs qu'un message doit porter pour etre exploitable. Ils refletent
# `to_message()` dans publisher.py, qui reste la definition du contrat.
CHAMPS_ATTENDUS = (
    "event_id",
    "source_table",
    "op",
    "pk",
    "before",
    "after",
    "changed_at",
    "tx_id",
    "published_at",
)

SCHEMA = pa.schema(
    [
        ("event_id", pa.int64()),
        ("source_table", pa.string()),
        ("op", pa.string()),
        ("pk", pa.string()),
        ("before", pa.string()),  # JSON brut, decode plus tard
        ("after", pa.string()),
        ("changed_at", pa.string()),
        ("tx_id", pa.int64()),  # frontiere de transaction, voir stg_events
        ("published_at", pa.string()),
        ("ingested_at", pa.string()),
    ]
)


def stop(signum, frame):  # noqa: ARG001
    global RUNNING
    RUNNING = False
    print("arret demande, ecriture du lot en cours...", flush=True)


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            "group.id": os.environ.get("GROUP_ID", "bronze-writer"),
            "auto.offset.reset": "earliest",
            # Le point important de ce fichier : c'est nous qui validons.
            "enable.auto.commit": False,
        }
    )


def resolve_storage() -> tuple[pafs.FileSystem, str]:
    """Retourne le systeme de fichiers et la racine ou ecrire.

    pyarrow traite le disque local, S3 et Cloud Storage a travers la meme
    interface : le reste du code ne sait pas lequel des trois il utilise.

    C'est ce qui a rendu le deploiement cloud peu couteux. Le choix de
    developper contre une API plutot que contre un produit, fait en
    semaine 3, se rembourse ici : passer de l'emulateur local a Google
    Cloud Storage tient dans une variable d'environnement.
    """
    backend = os.environ.get("BRONZE_BACKEND", "local")

    if backend == "s3":
        filesystem = pafs.S3FileSystem(
            access_key=os.environ["S3_ACCESS_KEY"],
            secret_key=os.environ["S3_SECRET_KEY"],
            endpoint_override=os.environ.get("S3_ENDPOINT", "s3:4566"),
            region=os.environ.get("S3_REGION", "us-east-1"),
            scheme=os.environ.get("S3_SCHEME", "http"),  # http local, https cloud
            allow_bucket_creation=False,
        )
        bucket = os.environ.get("S3_BUCKET", "mercato-bronze")
        prefix = os.environ.get("S3_PREFIX", "bronze")
        return filesystem, f"{bucket}/{prefix}"

    if backend == "gcs":
        # Les identifiants viennent du compte de service designe par
        # GOOGLE_APPLICATION_CREDENTIALS : pyarrow lit la variable seul,
        # on ne manipule aucun secret dans ce code.
        filesystem = pafs.GcsFileSystem(
            retry_time_limit=timedelta(seconds=60),
        )
        bucket = os.environ["GCS_BUCKET"]
        prefix = os.environ.get("GCS_PREFIX", "bronze")
        return filesystem, f"{bucket}/{prefix}"

    root = Path(os.environ.get("BRONZE_PATH", "/data/bronze"))
    root.mkdir(parents=True, exist_ok=True)
    return pafs.LocalFileSystem(), str(root)


def flush(buffer: dict[str, list[dict]], filesystem: pafs.FileSystem, root: str) -> int:
    """Ecrit un fichier Parquet par table source et par jour."""
    written = 0
    for (table, day), rows in buffer.items():
        if not rows:
            continue

        arrays = {name: [row.get(name) for row in rows] for name in SCHEMA.names}
        batch = pa.table(arrays, schema=SCHEMA)

        # Nom unique : deux ecritures concurrentes ne s'ecrasent jamais, et
        # une reecriture apres coupure cree un nouveau fichier au lieu
        # d'abimer l'ancien.
        stamp = datetime.now(UTC).strftime("%H%M%S")
        target = f"{root}/{table}/dt={day}/" f"part-{stamp}-{uuid.uuid4().hex[:8]}.parquet"

        filesystem.create_dir(f"{root}/{table}/dt={day}", recursive=True)
        with filesystem.open_output_stream(target) as sink:
            pq.write_table(batch, sink, compression="snappy")
        written += len(rows)
    return written


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    topic = os.environ.get("TOPIC", "mercato.changes")
    filesystem, root = resolve_storage()
    flush_rows = int(os.environ.get("FLUSH_ROWS", "2000"))
    flush_seconds = float(os.environ.get("FLUSH_SECONDS", "30"))

    consumer = build_consumer()
    consumer.subscribe([topic])
    backend = os.environ.get("BRONZE_BACKEND", "local")
    print(f"consumer demarre sur {topic}, ecriture {backend} dans {root}", flush=True)

    buffer: dict[tuple[str, str], list[dict]] = defaultdict(list)
    buffered = 0
    rebuts = 0
    total = 0
    last_flush = time.time()

    def write_and_commit() -> None:
        nonlocal buffered, total, last_flush
        if buffered == 0:
            last_flush = time.time()
            return
        written = flush(buffer, filesystem, root)  # 1 et 2 : on ecrit d'abord
        consumer.commit(asynchronous=False)  # 3 : on valide seulement apres
        total += written
        print(f"{written} evenements ecrits en bronze (total {total})", flush=True)
        buffer.clear()
        buffered = 0
        last_flush = time.time()

    while RUNNING:
        message = consumer.poll(1.0)

        if message is None:
            if time.time() - last_flush >= flush_seconds:
                write_and_commit()
            continue

        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                print(f"erreur kafka : {message.error()}", flush=True)
            continue

        try:
            payload = json.loads(message.value().decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            # Un message illisible ne doit pas bloquer le flux. En production
            # il partirait dans une file de rebut ; ici on le signale.
            print(f"message illisible ignore : {exc}", flush=True)
            rebuts += 1
            continue

        # Message lisible mais incomplet. Le cas s'est produit : un second
        # producteur (la reconciliation) avait recopie le format au lieu de
        # le partager, et avait oublie un champ. Le consumer plantait, ne
        # validait donc jamais sa position, et relisait le meme message a
        # l'infini - un seul message defectueux arretait toute la chaine.
        #
        # Un message qu'on ne sait pas traiter se met de cote ; il ne prend
        # pas le flux en otage.
        manquants = [champ for champ in CHAMPS_ATTENDUS if champ not in payload]
        if manquants:
            print(
                f"message incomplet ignore (champs absents : " f"{', '.join(manquants)})",
                flush=True,
            )
            rebuts += 1
            continue

        day = payload["changed_at"][:10]
        buffer[(payload["source_table"], day)].append(
            {
                "event_id": payload["event_id"],
                "source_table": payload["source_table"],
                "op": payload["op"],
                "pk": payload["pk"],
                "before": json.dumps(payload["before"]) if payload["before"] else None,
                "after": json.dumps(payload["after"]) if payload["after"] else None,
                "changed_at": payload["changed_at"],
                "tx_id": payload["tx_id"],
                "published_at": payload["published_at"],
                "ingested_at": datetime.now(UTC).isoformat(),
            }
        )
        buffered += 1

        if buffered >= flush_rows or time.time() - last_flush >= flush_seconds:
            write_and_commit()

    write_and_commit()
    consumer.close()
    print(
        f"arret propre, {total} evenements ecrits en bronze, " f"{rebuts} messages mis de cote",
        flush=True,
    )


if __name__ == "__main__":
    main()
