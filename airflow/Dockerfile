FROM apache/airflow:2.10.5-python3.12
# duckdb : l'entrepot. pyarrow : lecture des fichiers bronze sur S3.
# confluent-kafka : la reconciliation republie depuis la boutique vers Kafka,
# en empruntant le chemin normal plutot qu'un raccourci.
# dbt-bigquery : la cible `prod`. Installe des le local pour que la commande
# soit la meme des deux cotes - un outil qu'on n'a qu'en production est un
# outil qu'on decouvre en production.
RUN pip install --no-cache-dir \
      duckdb==1.1.3 \
      pyarrow==18.1.0 \
      dbt-duckdb==1.9.1 \
      confluent-kafka==2.6.1 \
      dbt-bigquery==1.9.1
