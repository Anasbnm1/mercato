.PHONY: up down logs psql stats reset verify bronze topic chaos airflow dag warehouse s3 dbt dbt-test gold sla fraicheur alertes latence panne ecart repare portabilite cloud-debug ci lint echantillon

up:          ## demarre la boutique et le generateur
	docker compose up -d --build
	@echo "boutique demarree - make logs pour suivre"

down:        ## arrete tout, garde les donnees
	docker compose down

logs:        ## suit le generateur
	docker compose logs -f generator

psql:        ## ouvre un shell SQL sur la boutique
	docker compose exec postgres psql -U mercato -d shop

stats:       ## etat de la boutique et de l'outbox
	@docker compose exec -T postgres psql -U mercato -d shop -f /dev/stdin < sql/stats.sql

reset:       ## efface tout et repart de zero
	docker compose down -v

verify:      ## compare l'outbox a la couche bronze (completude)
	docker compose run --rm --no-deps consumer python verify.py

bronze:      ## compte les fichiers parquet ecrits dans le stockage objet
	@docker compose exec -T s3 awslocal s3 ls s3://mercato-bronze/bronze/ --recursive | wc -l

topic:       ## etat du topic kafka
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:9092 --describe --topic mercato.changes

chaos:       ## coupe brutalement kafka et le consumer, puis redemarre
	docker compose kill -s SIGKILL consumer kafka
	sleep 5
	docker compose up -d
	@echo "redemarre - laisse rattraper puis lance make verify"

airflow:     ## ouvre l'interface Airflow (admin / admin)
	@echo "http://localhost:8080 - admin / admin"

dag:         ## declenche le chargement bronze -> entrepot
	docker compose exec airflow-scheduler airflow dags trigger bronze_to_warehouse

warehouse:   ## etat de l'entrepot DuckDB
	docker compose exec -T airflow-scheduler python -c "import duckdb; c=duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True); print('lignes   :', c.execute('SELECT count(*) FROM raw_events').fetchone()[0]); print('distincts:', c.execute('SELECT count(DISTINCT event_id) FROM raw_events').fetchone()[0]); print('fichiers :', c.execute('SELECT count(*) FROM _loaded_files').fetchone()[0])"

s3:          ## liste les fichiers du stockage objet
	docker compose exec s3 awslocal s3 ls s3://mercato-bronze/bronze/ --recursive

dbt:         ## reconstruit les modeles et lance les tests
	docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt build --profiles-dir /opt/airflow/dbt

dbt-test:    ## lance uniquement les tests de qualite
	docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt test --profiles-dir /opt/airflow/dbt

gold:        ## apercu des tables servies aux analystes
	docker compose exec -T airflow-scheduler python -c "import duckdb; c=duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True); [print(t[0], ':', c.execute('select count(*) from main.'+t[0]).fetchone()[0], 'lignes') for t in c.execute(\"select table_name from information_schema.tables where table_schema='main' and (table_name like 'fct_%' or table_name like 'dim_%' or table_name like 'agg_%') order by 1\").fetchall()]"

sla:         ## controle le contrat de service de bout en bout
	docker compose exec -w /opt/airflow/quality airflow-scheduler python sla.py

fraicheur:   ## fraicheur de l'ingestion vue par dbt
	docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt source freshness --profiles-dir /opt/airflow/dbt

alertes:     ## journal des alertes emises
	@docker compose exec -T airflow-scheduler sh -c "tail -n 30 /data/alerts.log 2>/dev/null || echo 'aucune alerte emise'"

latence:     ## ou le temps passe entre la boutique et l'entrepot
	@docker compose exec -T airflow-scheduler python -c "import duckdb,sys; c=duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True); print(c.execute('select heure, evenements, outbox_median_s, kafka_median_s, dag_median_s, total_median_s, total_p95_s from ops_latence_par_etape order by heure desc limit 12').df().to_string(index=False))"

panne:       ## coupe le publisher : simule une panne d'ingestion silencieuse
	docker compose stop publisher
	@echo "publisher arrete - la boutique continue d'ecrire, plus rien n'arrive."
	@echo "lance 'make sla' dans quelques minutes, puis 'docker compose start publisher'"

ecart:       ## constate les evenements manquants sans rien republier
	docker compose exec -w /opt/airflow/quality airflow-scheduler python reconcile.py --dry-run

repare:      ## republie les evenements manquants depuis la boutique
	docker compose exec -w /opt/airflow/quality airflow-scheduler python reconcile.py

portabilite: ## verifie que les macros produisent du BigQuery valide
	docker compose exec -w /opt/airflow/quality airflow-scheduler python test_portabilite.py

cloud-debug: ## teste la connexion BigQuery (droits, region) sans rien ecrire
	docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt debug --profiles-dir /opt/airflow/dbt --target prod

ci:          ## rejoue exactement ce que fait la CI GitHub Actions
	docker compose exec -w /opt/airflow/dbt airflow-scheduler sh -c "rm -f /tmp/ci.duckdb && CI_WAREHOUSE=/tmp/ci.duckdb dbt build --profiles-dir . --target ci --exclude tag:fraicheur --vars '{cutoff_lag_seconds: 0}'"
	docker compose exec -w /opt/airflow/quality airflow-scheduler python test_portabilite.py
	docker compose config --quiet && echo "composition valide"

lint:        ## analyse et met en forme le code Python
	docker run --rm -v "$(CURDIR)":/w -w /w ghcr.io/astral-sh/ruff:0.8.4 check --fix generator ingestion quality airflow/dags
	docker run --rm -v "$(CURDIR)":/w -w /w ghcr.io/astral-sh/ruff:0.8.4 format generator ingestion quality airflow/dags

echantillon: ## regenere l'echantillon fige de la CI depuis l'entrepot reel
	docker compose exec -w /opt/airflow/quality airflow-scheduler python extraire_echantillon.py
