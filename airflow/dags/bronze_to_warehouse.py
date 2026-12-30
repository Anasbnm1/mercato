"""Mercato - chargement de la couche bronze vers l'entrepot.

Lit les fichiers Parquet deposes par le consumer dans le stockage objet et
les charge dans DuckDB, dans une table `raw_events` qui reste le reflet
fidele de ce que la boutique a produit.

Idempotence
-----------
Le DAG tient la liste des fichiers deja charges dans `_loaded_files`.
Un fichier deja vu est saute. Relancer le DAG dix fois d'affilee ne change
donc rien au resultat - c'est la propriete qui rend les reprises et les
rattrapages sans danger.

Un deuxieme filet existe au niveau de l'evenement : l'insertion ignore les
`event_id` deja presents. Il sert quand un meme evenement a ete ecrit dans
deux fichiers differents, ce qui arrive apres une coupure du consumer
(garantie au-moins-une-fois, voir docs/decisions.md).

Pourquoi DuckDB
---------------
C'est un entrepot dans un fichier : rien a administrer, du SQL analytique
standard. Le passage a BigQuery en semaine 7 ne changera pas la logique,
seulement la connexion.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow.dataset as ds
import pyarrow.fs as pafs

# Le module d'alerte vit dans quality/, monte dans le conteneur et place
# sur le PYTHONPATH. Il est partage avec le script de controle lance a la
# main : une seule facon d'emettre une alerte dans tout le projet.
from alert import notifier

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

WAREHOUSE = os.environ.get("WAREHOUSE_PATH", "/data/warehouse/mercato.duckdb")

RAW_COLUMNS = [
    "event_id",
    "source_table",
    "op",
    "pk",
    "before",
    "after",
    "changed_at",
    "tx_id",
    "published_at",
    "ingested_at",
]


def storage() -> tuple[pafs.FileSystem, str]:
    """Ou lire la couche bronze : emulateur local, S3 ou Cloud Storage.

    Meme bascule que dans le consumer, et pour la meme raison : le DAG ne
    sait pas ou vivent les fichiers, il sait seulement les lire.
    """
    backend = os.environ.get("BRONZE_BACKEND", "s3")

    if backend == "gcs":
        filesystem = pafs.GcsFileSystem()
        root = f"{os.environ['GCS_BUCKET']}/" f"{os.environ.get('GCS_PREFIX', 'bronze')}"
        return filesystem, root

    filesystem = pafs.S3FileSystem(
        access_key=os.environ["S3_ACCESS_KEY"],
        secret_key=os.environ["S3_SECRET_KEY"],
        endpoint_override=os.environ.get("S3_ENDPOINT", "s3:4566"),
        region=os.environ.get("S3_REGION", "us-east-1"),
        scheme=os.environ.get("S3_SCHEME", "http"),
        allow_bucket_creation=False,
    )
    root = (
        f"{os.environ.get('S3_BUCKET', 'mercato-bronze')}/"
        f"{os.environ.get('S3_PREFIX', 'bronze')}"
    )
    return filesystem, root


def warehouse() -> duckdb.DuckDBPyConnection:
    Path(WAREHOUSE).parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(WAREHOUSE)


def alerter_sur_echec(contexte) -> None:
    """Appele par Airflow des qu'une tache de ce DAG echoue definitivement.

    Pourquoi ici plutot que dans chaque tache : une alerte posee tache par
    tache finit toujours par en oublier une, et c'est celle-la qui tombe.
    Le rappel au niveau du DAG couvre ce qui existe aujourd'hui et ce qui
    sera ajoute demain.
    """
    instance = contexte.get("task_instance")
    notifier(
        "critique",
        f"tache en echec : {instance.task_id}",
        {
            "dag": instance.dag_id,
            "tache": instance.task_id,
            "execution": str(contexte.get("logical_date")),
            "tentative": instance.try_number,
            "erreur": str(contexte.get("exception"))[:500],
        },
    )


@dag(
    dag_id="bronze_to_warehouse",
    description="Charge les fichiers bronze dans DuckDB, une seule fois chacun",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    # DuckDB n'accepte qu'un seul ecrivain a la fois : deux executions
    # simultanees se bloqueraient l'une l'autre. On serialise explicitement
    # plutot que de decouvrir le probleme en production.
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        # Le rappel ne part qu'apres la derniere tentative : alerter des
        # la premiere erreur transforme un hoquet reseau en reveil nocturne.
        "on_failure_callback": alerter_sur_echec,
    },
    tags=["mercato", "bronze"],
)
def bronze_to_warehouse():
    @task
    def prepare_warehouse() -> str:
        """Cree les tables si elles n'existent pas. Ne detruit jamais rien."""
        con = warehouse()
        con.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                event_id      BIGINT,
                source_table  VARCHAR,
                op            VARCHAR,
                pk            VARCHAR,
                before        VARCHAR,
                after         VARCHAR,
                changed_at    VARCHAR,
                tx_id         BIGINT,
                published_at  VARCHAR,
                ingested_at   VARCHAR,
                source_file   VARCHAR,
                loaded_at     TIMESTAMP DEFAULT current_timestamp
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS _loaded_files (
                path       VARCHAR PRIMARY KEY,
                rows       BIGINT,
                loaded_at  TIMESTAMP DEFAULT current_timestamp
            )
        """)
        con.close()
        return WAREHOUSE

    @task
    def list_new_files(_: str) -> list[str]:
        """Les fichiers presents dans bronze, moins ceux deja charges."""
        filesystem, root = storage()
        selector = pafs.FileSelector(root, recursive=True, allow_not_found=True)
        present = {
            info.path
            for info in filesystem.get_file_info(selector)
            if info.path.endswith(".parquet")
        }

        con = warehouse()
        already = {row[0] for row in con.execute("SELECT path FROM _loaded_files").fetchall()}
        con.close()

        new_files = sorted(present - already)
        print(
            f"{len(present)} fichiers en bronze, {len(already)} deja charges, "
            f"{len(new_files)} a charger"
        )
        return new_files

    @task
    def load(new_files: list[str]) -> dict:
        """Charge les nouveaux fichiers, un par un, dans la meme transaction
        que l'enregistrement de leur nom. Un fichier compte comme charge
        seulement si ses lignes le sont aussi."""
        if not new_files:
            print("rien a charger")
            return {"files": 0, "rows": 0}

        filesystem, _ = storage()
        con = warehouse()
        loaded_rows = 0

        for path in new_files:
            table = ds.dataset(path, filesystem=filesystem, format="parquet").to_table()
            con.register("incoming", table)

            # Evolution de schema. La couche bronze est immuable : les
            # fichiers ecrits avant l'ajout d'une colonne ne l'auront
            # jamais. Un chargeur qui exige toutes les colonnes refuse
            # donc de relire l'historique - et c'est l'historique qui sert
            # justement a rejouer.
            #
            # On construit la projection a partir de ce que le fichier
            # contient reellement, en comblant les absents par NULL.
            presentes = set(table.column_names)
            projection = ", ".join(
                f"i.{colonne}"
                if colonne in presentes
                else f"CAST(NULL AS {'BIGINT' if colonne == 'tx_id' else 'VARCHAR'}) AS {colonne}"
                for colonne in RAW_COLUMNS
            )

            con.execute("BEGIN TRANSACTION")
            # L'anti-jointure sur event_id absorbe les doublons venus
            # d'une republication apres coupure.
            con.execute(
                f"""
                INSERT INTO raw_events ({", ".join(RAW_COLUMNS)}, source_file)
                SELECT {projection}, ?
                FROM incoming i
                WHERE NOT EXISTS (
                    SELECT 1 FROM raw_events r WHERE r.event_id = i.event_id
                )
            """,
                (path,),
            )
            con.execute(
                "INSERT INTO _loaded_files (path, rows) VALUES (?, ?)",
                (path, table.num_rows),
            )
            con.execute("COMMIT")
            con.unregister("incoming")
            loaded_rows += table.num_rows

        total = con.execute("SELECT count(*) FROM raw_events").fetchone()[0]
        con.close()
        print(
            f"{len(new_files)} fichiers charges, {loaded_rows} lignes lues, "
            f"{total} evenements dans l'entrepot"
        )
        return {"files": len(new_files), "rows": loaded_rows, "total": total}

    @task
    def report(result: dict) -> None:
        """Etat de l'entrepot apres chargement."""
        con = warehouse()
        rows = con.execute("""
            SELECT source_table,
                   count(*) FILTER (WHERE op = 'c') AS creations,
                   count(*) FILTER (WHERE op = 'u') AS modifications,
                   count(*) FILTER (WHERE op = 'd') AS suppressions,
                   count(*)                         AS total
            FROM raw_events GROUP BY 1 ORDER BY 5 DESC
        """).fetchall()
        distinct = con.execute(
            "SELECT count(DISTINCT event_id), count(*) FROM raw_events"
        ).fetchone()
        con.close()

        print(f"chargement : {result['files']} fichiers")
        for row in rows:
            print(f"  {row[0]:<13} c={row[1]:<7} u={row[2]:<7} " f"d={row[3]:<5} total={row[4]}")
        print(f"evenements distincts : {distinct[0]} / lignes : {distinct[1]}")
        if distinct[0] != distinct[1]:
            raise ValueError(
                "doublons d'event_id dans raw_events : " "l'anti-jointure n'a pas joue son role"
            )

    # dbt tourne APRES le chargement, dans la meme execution : charger sans
    # transformer laisserait l'entrepot dans un etat incoherent entre deux
    # passages. `dbt build` enchaine modeles et tests - si un test echoue,
    # la tache echoue, et Airflow le signale.
    transform = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/airflow/dbt && " "dbt build --profiles-dir /opt/airflow/dbt --target dev"
        ),
    )

    # Le controle du contrat de service tourne APRES dbt, donc sur les
    # tables reellement servies. Le lancer avant mesurerait l'etat de
    # l'execution precedente - une mesure juste au mauvais moment.
    #
    # Pas de retries ici : si le contrat est rompu, il le sera encore dans
    # une minute. Reessayer ne ferait que retarder l'alerte.
    controle = BashOperator(
        task_id="controle_sla",
        bash_command="cd /opt/airflow/quality && python sla.py",
        retries=0,
    )

    ready = prepare_warehouse()
    loaded = load(list_new_files(ready))
    report(loaded) >> transform >> controle


bronze_to_warehouse()
