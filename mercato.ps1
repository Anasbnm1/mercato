# Mercato - les memes commandes que le Makefile, pour Windows.
#
# `make` n'est pas installe par defaut sur Windows. Plutot que de demander
# a chaque personne qui clone le depot d'installer un outil Unix, le depot
# porte les deux : un Makefile pour Linux et macOS, ce script pour Windows.
#
# Les deux appellent exactement les memes commandes Docker. S'ils
# divergeaient, l'un des deux mentirait.
#
# Usage :
#   .\mercato.ps1              liste les commandes
#   .\mercato.ps1 up           demarre la chaine
#   .\mercato.ps1 sla          controle le contrat de service

param([string]$Commande = "aide")

# PAS "Stop" ici. En PowerShell 5.1, une commande native qui ecrit sur
# la sortie d'erreur declenche une exception terminante avec ce reglage -
# et nos outils ecrivent volontairement les alertes sur stderr. Le script
# s'arreterait donc exactement quand il a quelque chose a dire.
$ErrorActionPreference = "Continue"
Set-Location -Path $PSScriptRoot

# Note : on appelle `docker compose` directement plutot que par une
# fonction d'aide. PowerShell lie les arguments d'une FONCTION avant de
# les transmettre, et prend `-w` pour une abreviation ambigue de
# -WarningAction. Une commande native, elle, recoit ses arguments tels
# quels. C'est le genre de detail qui fait perdre une heure.
function Confirm-Sortie {
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$Commandes = [ordered]@{
    "up"          = "demarre la boutique et toute la chaine"
    "down"        = "arrete tout, garde les donnees"
    "reset"       = "efface tout et repart de zero"
    "logs"        = "suit le generateur"
    "psql"        = "ouvre un shell SQL sur la boutique"
    "stats"       = "etat de la boutique et de l'outbox"
    "topic"       = "etat du topic kafka"
    "bronze"      = "compte les fichiers parquet du stockage objet"
    "verify"      = "compare l'outbox a la couche bronze"
    "chaos"       = "coupe brutalement kafka et le consumer"
    "airflow"     = "rappelle l'adresse de l'interface Airflow"
    "dag"         = "declenche le chargement bronze -> entrepot"
    "warehouse"   = "etat de l'entrepot DuckDB"
    "dbt"         = "reconstruit les modeles et lance les tests"
    "dbt-test"    = "lance uniquement les tests de qualite"
    "gold"        = "apercu des tables servies aux analystes"
    "sla"         = "controle le contrat de service de bout en bout"
    "fraicheur"   = "fraicheur de l'ingestion vue par dbt"
    "alertes"     = "journal des alertes emises"
    "latence"     = "ou le temps passe entre la boutique et l'entrepot"
    "panne"       = "coupe le publisher : panne d'ingestion silencieuse"
    "ecart"       = "constate les evenements manquants sans republier"
    "repare"      = "republie les evenements manquants depuis la boutique"
    "portabilite" = "verifie que les macros produisent du BigQuery valide"
    "cloud-debug" = "teste la connexion BigQuery sans rien ecrire"
    "ci"          = "rejoue ce que fait la CI GitHub Actions"
    "lint"        = "analyse et met en forme le code Python"
    "echantillon" = "regenere l'echantillon fige de la CI"
}

switch ($Commande) {

    "aide" {
        Write-Host ""
        Write-Host "Mercato - commandes disponibles" -ForegroundColor Cyan
        Write-Host ""
        foreach ($nom in $Commandes.Keys) {
            Write-Host ("  {0,-13} {1}" -f $nom, $Commandes[$nom])
        }
        Write-Host ""
        Write-Host "  Exemple : .\mercato.ps1 sla"
        Write-Host ""
    }

    "up" {
        docker compose up -d --build
        Write-Host "chaine demarree - .\mercato.ps1 logs pour suivre" -ForegroundColor Green
    }

    "down"  { docker compose down }
    "reset" { docker compose down -v }
    "logs"  { docker compose logs -f generator }
    "psql"  { docker compose exec postgres psql -U mercato -d shop }

    "stats" {
        Get-Content sql/stats.sql | docker compose exec -T postgres psql -U mercato -d shop -f /dev/stdin
    }

    "topic" {
        docker compose exec kafka /opt/kafka/bin/kafka-topics.sh `
            --bootstrap-server localhost:9092 --describe --topic mercato.changes
    }

    "bronze" {
        $lignes = docker compose exec -T s3 awslocal s3 ls s3://mercato-bronze/bronze/ --recursive
        Write-Host ("{0} objets en bronze" -f ($lignes | Measure-Object -Line).Lines)
    }

    "verify" { docker compose run --rm --no-deps consumer python verify.py }

    "chaos" {
        docker compose kill -s SIGKILL consumer kafka
        Start-Sleep -Seconds 5
        docker compose up -d
        Write-Host "redemarre - laisser rattraper, puis .\mercato.ps1 verify" -ForegroundColor Yellow
    }

    "airflow" { Write-Host "http://localhost:8080 - admin / admin" }

    "dag" { docker compose exec airflow-scheduler airflow dags trigger bronze_to_warehouse }

    "warehouse" {
        docker compose exec -T airflow-scheduler python -c @"
import duckdb
c = duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True)
print('lignes   :', c.execute('SELECT count(*) FROM raw_events').fetchone()[0])
print('distincts:', c.execute('SELECT count(DISTINCT event_id) FROM raw_events').fetchone()[0])
print('fichiers :', c.execute('SELECT count(*) FROM _loaded_files').fetchone()[0])
"@
    }

    "dbt"      { docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt build --profiles-dir /opt/airflow/dbt }
    "dbt-test" { docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt test --profiles-dir /opt/airflow/dbt }

    "gold" {
        docker compose exec -T airflow-scheduler python -c @"
import duckdb
c = duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True)
tables = c.execute(
    "SELECT table_name FROM information_schema.tables WHERE table_schema='main' "
    "AND (table_name LIKE 'fct_%' OR table_name LIKE 'dim_%' OR table_name LIKE 'agg_%') "
    "ORDER BY 1").fetchall()
for (nom,) in tables:
    print(nom, ':', c.execute('SELECT count(*) FROM main.' + nom).fetchone()[0], 'lignes')
"@
    }

    "sla"       { docker compose exec -w /opt/airflow/quality airflow-scheduler python sla.py }
    "fraicheur" { docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt source freshness --profiles-dir /opt/airflow/dbt }

    "alertes" {
        docker compose exec -T airflow-scheduler sh -c "tail -n 30 /data/alerts.log 2>/dev/null || echo 'aucune alerte emise'"
    }

    "latence" {
        docker compose exec -T airflow-scheduler python -c @"
import duckdb
c = duckdb.connect('/data/warehouse/mercato.duckdb', read_only=True)
print(c.execute('SELECT heure, evenements, outbox_median_s, kafka_median_s, '
                'dag_median_s, total_median_s, total_p95_s '
                'FROM ops_latence_par_etape ORDER BY heure DESC LIMIT 12').df().to_string(index=False))
"@
    }

    "panne" {
        docker compose stop publisher
        Write-Host "publisher arrete - la boutique ecrit toujours, plus rien n'arrive." -ForegroundColor Yellow
        Write-Host "Lancer .\mercato.ps1 sla dans quelques minutes, puis : docker compose start publisher"
    }

    "ecart"  { docker compose exec -w /opt/airflow/quality airflow-scheduler python reconcile.py --dry-run }
    "repare" { docker compose exec -w /opt/airflow/quality airflow-scheduler python reconcile.py }

    "portabilite" { docker compose exec -w /opt/airflow/quality airflow-scheduler python test_portabilite.py }
    "cloud-debug" { docker compose exec -w /opt/airflow/dbt airflow-scheduler dbt debug --profiles-dir /opt/airflow/dbt --target prod }
    "echantillon" { docker compose exec -w /opt/airflow/quality airflow-scheduler python extraire_echantillon.py }

    "ci" {
        Write-Host "--- modeles et tests sur l'echantillon fige ---" -ForegroundColor Cyan
        docker compose exec -w /opt/airflow/dbt airflow-scheduler sh -c `
            "rm -f /tmp/ci.duckdb && CI_WAREHOUSE=/tmp/ci.duckdb dbt build --profiles-dir . --target ci --exclude tag:fraicheur --vars '{cutoff_lag_seconds: 0}'"
        Write-Host "--- dialecte BigQuery ---" -ForegroundColor Cyan
        docker compose exec -w /opt/airflow/quality airflow-scheduler python test_portabilite.py
        Write-Host "--- composition ---" -ForegroundColor Cyan
        docker compose config --quiet
        Write-Host "composition valide" -ForegroundColor Green
    }

    "lint" {
        $racine = $PSScriptRoot -replace '\\', '/'
        & docker run --rm -v "${racine}:/w" -w /w ghcr.io/astral-sh/ruff:0.8.4 check --fix generator ingestion quality airflow/dags
        & docker run --rm -v "${racine}:/w" -w /w ghcr.io/astral-sh/ruff:0.8.4 format generator ingestion quality airflow/dags
    }

    default {
        Write-Host "Commande inconnue : $Commande" -ForegroundColor Red
        Write-Host "Lancer .\mercato.ps1 sans argument pour la liste."
        exit 1
    }
}
