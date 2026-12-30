"""Mercato - controle de bout en bout de la couche bronze.

Repond a une seule question, la seule qui compte apres une coupure :
est-ce que TOUT ce que la boutique a produit est arrive en bronze ?

Compare la table `outbox` (la verite de la source) aux fichiers Parquet
deja ecrits, et signale separement ce qui manque et ce qui est en double.
Un doublon est acceptable - la chaine est en au-moins-une-fois. Une perte
ne l'est pas.
"""

from __future__ import annotations

import os

import psycopg2
import pyarrow.dataset as ds
import pyarrow.fs as pafs
from consumer import resolve_storage


def outbox_ids() -> set[int]:
    conn = psycopg2.connect(
        host=os.environ.get("PGHOST", "postgres"),
        user=os.environ.get("PGUSER", "mercato"),
        password=os.environ.get("PGPASSWORD", "mercato"),
        dbname=os.environ.get("PGDATABASE", "shop"),
    )
    with conn, conn.cursor() as cur:
        cur.execute("SELECT event_id FROM outbox")
        ids = {row[0] for row in cur.fetchall()}
    conn.close()
    return ids


def bronze_files(filesystem, root: str) -> list[str]:
    """Liste les fichiers Parquet, que la racine soit sur S3 ou sur disque."""
    selector = pafs.FileSelector(root, recursive=True, allow_not_found=True)
    return [
        info.path for info in filesystem.get_file_info(selector) if info.path.endswith(".parquet")
    ]


def bronze_ids(filesystem, files: list[str]) -> list[int]:
    if not files:
        return []
    dataset = ds.dataset(files, filesystem=filesystem, format="parquet")
    table = dataset.to_table(columns=["event_id"])
    return table.column("event_id").to_pylist()


def main() -> None:
    filesystem, root = resolve_storage()
    source = outbox_ids()
    paths = bronze_files(filesystem, root)
    landed = bronze_ids(filesystem, paths)
    unique = set(landed)

    missing = source - unique
    duplicates = len(landed) - len(unique)
    files = len(paths)

    print("--- Controle bronze ---")
    print(f"evenements dans l'outbox   : {len(source)}")
    print(f"lignes ecrites en bronze   : {len(landed)}")
    print(f"evenements distincts       : {len(unique)}")
    print(f"fichiers parquet           : {files}")
    print(f"doublons (tolere)          : {duplicates}")
    print(f"MANQUANTS (interdit)       : {len(missing)}")

    if missing:
        apercu = sorted(missing)[:10]
        print(f"exemples d'event_id perdus : {apercu}")
        print("ECHEC : la chaine a perdu des evenements.")
        raise SystemExit(1)

    print("OK : aucune perte. Completude 100 %.")


if __name__ == "__main__":
    main()
