# Déploiement sur Google Cloud - pas à pas

Document **rejouable**. Chaque commande a été écrite pour être copiée telle
quelle, dans l'ordre. Si l'une échoue, la suivante n'a pas de sens.

> **Terraform est volontairement absent.** Décrire une infrastructure qu'on
> n'a jamais déployée à la main, c'est automatiser ce qu'on ne comprend pas.
> Ce document est le brouillon du futur fichier Terraform : il en contient
> déjà la liste exacte des ressources. Voir `docs/decisions.md`.

---

## 0. Ce que l'on déploie, et ce que l'on ne déploie pas

| Composant | Local | Cloud | Pourquoi |
|---|---|---|---|
| Boutique PostgreSQL | conteneur | **reste en local** | c'est le système source simulé ; une vraie entreprise l'a déjà |
| Générateur | conteneur | **reste en local** | il simule les clients |
| Kafka | conteneur | **reste en local** | voir §7 |
| Couche bronze | LocalStack | **Cloud Storage** | stockage objet durable |
| Entrepôt | DuckDB | **BigQuery** | entrepôt analytique |
| Airflow | conteneur | **reste en local** | voir §7 |

Autrement dit : **la donnée part dans le cloud, l'orchestration reste ici.**

C'est un choix assumé, pas un renoncement. Le but de cette semaine est de
faire fonctionner la chaîne contre de vrais services managés et d'en
mesurer le coût réel. Déplacer Airflow (Cloud Composer) coûte environ
300 $ par mois pour un projet d'apprentissage : la dépense n'apprend rien
de plus que ce document.

---

## 1. Prérequis

- Un compte Google Cloud avec la facturation activée.
- Le crédit d'essai de 300 $ suffit très largement - voir §8 pour le coût réel.
- `gcloud` installé : <https://cloud.google.com/sdk/docs/install>

```bash
gcloud version
gcloud auth login
```

---

## 2. Le projet

```bash
export PROJET="mercato-$(date +%Y%m%d)"
export REGION="europe-west1"          # Belgique : le plus proche du Maroc
export COMPTE_FACTURATION="$(gcloud billing accounts list --format='value(name)' | head -1)"

gcloud projects create "$PROJET" --name="Mercato"
gcloud billing projects link "$PROJET" --billing-account="$COMPTE_FACTURATION"
gcloud config set project "$PROJET"
```

Vérification - doit afficher le nom du projet :

```bash
gcloud config get-value project
```

### Activer les services

Rien n'est activé par défaut sur un projet neuf. C'est volontaire : on ne
paie que ce qu'on allume.

```bash
gcloud services enable \
  storage.googleapis.com \
  bigquery.googleapis.com
```

Comptez une minute. Les commandes suivantes échoueront tant que ce n'est
pas terminé.

---

## 3. La couche bronze : un seau Cloud Storage

```bash
export SEAU="${PROJET}-bronze"

gcloud storage buckets create "gs://${SEAU}" \
  --location="$REGION" \
  --uniform-bucket-level-access \
  --public-access-prevention
```

Trois options, trois raisons :

- `--location=europe-west1` - le seau et le jeu de données BigQuery doivent
  être dans la **même région**, sinon les requêtes échouent. C'est l'erreur
  la plus fréquente, et le message d'erreur ne la nomme pas clairement.
- `--uniform-bucket-level-access` - les droits se gèrent au niveau du seau,
  pas objet par objet. Les ACL par objet sont un héritage, et une source
  classique de fuite accidentelle.
- `--public-access-prevention` - interdit structurellement de rendre le seau
  public, même par erreur. Une couche bronze contient des données clients.

### Cycle de vie : la facture qu'on oublie

Sans règle, bronze grossit indéfiniment. Le générateur produit environ
18 événements par seconde, soit à peu près 1,5 Go par mois en Parquet.
Ce n'est rien - jusqu'à ce qu'on l'oublie pendant un an.

```bash
cat > /tmp/cycle-de-vie.json << 'EOF'
{
  "rule": [
    {
      "action": {"type": "SetStorageClass", "storageClass": "NEARLINE"},
      "condition": {"age": 30}
    },
    {
      "action": {"type": "Delete"},
      "condition": {"age": 365}
    }
  ]
}
EOF

gcloud storage buckets update "gs://${SEAU}" \
  --lifecycle-file=/tmp/cycle-de-vie.json
```

Au-delà de 30 jours les fichiers passent en classe Nearline (environ moitié
prix, lecture facturée) ; au-delà d'un an ils sont supprimés. La couche
bronze sert à rejouer un incident récent, pas à archiver pour toujours.

---

## 4. L'entrepôt : un jeu de données BigQuery

```bash
export JEU="mercato"

bq --location="$REGION" mk --dataset \
  --description="Entrepôt Mercato - bronze chargé, silver, gold" \
  "${PROJET}:${JEU}"
```

**La région doit être identique à celle du seau.** BigQuery refuse de lire
un fichier Cloud Storage situé dans une autre région, et le dira tard.

---

## 5. Le compte de service

Un compte de service est une identité pour une machine. Il ne faut jamais
faire tourner un pipeline sous son propre compte personnel : le jour où
l'on quitte l'organisation, tout s'arrête.

```bash
export SERVICE="mercato-pipeline"

gcloud iam service-accounts create "$SERVICE" \
  --display-name="Pipeline Mercato"

export COURRIEL="${SERVICE}@${PROJET}.iam.gserviceaccount.com"
```

### Les droits, au plus juste

```bash
# Écrire et lire les fichiers bronze - sur CE seau seulement.
gcloud storage buckets add-iam-policy-binding "gs://${SEAU}" \
  --member="serviceAccount:${COURRIEL}" \
  --role="roles/storage.objectAdmin"

# Créer et remplir les tables - sur CE jeu de données seulement.
bq add-iam-policy-binding \
  --member="serviceAccount:${COURRIEL}" \
  --role="roles/bigquery.dataEditor" \
  "${PROJET}:${JEU}"

# Lancer des requêtes. Ce droit-là est forcément au niveau du projet :
# une requête n'appartient pas à un jeu de données.
gcloud projects add-iam-policy-binding "$PROJET" \
  --member="serviceAccount:${COURRIEL}" \
  --role="roles/bigquery.jobUser"
```

Le réflexe du débutant est `roles/editor` sur le projet, « pour que ça
marche ». Ça marche, et ça donne au pipeline le droit de supprimer la base
de facturation. Les trois rôles ci-dessus sont le strict nécessaire, chacun
porté par la plus petite ressource possible.

### La clé

```bash
mkdir -p secrets
gcloud iam service-accounts keys create secrets/gcp.json \
  --iam-account="$COURRIEL"
```

> **`secrets/` est dans le `.gitignore`.** Vérifiez-le avant de committer :
> ```bash
> git check-ignore -v secrets/gcp.json
> ```
> Une clé de compte de service poussée sur GitHub est détectée et exploitée
> en quelques minutes. Si cela arrive :
> ```bash
> gcloud iam service-accounts keys delete CLE_ID --iam-account="$COURRIEL"
> ```
> La supprimer suffit ; réécrire l'historique Git ne suffit pas.

---

## 6. Basculer le pipeline

Toute la configuration passe par l'environnement. Aucun fichier du dépôt ne
change.

```bash
cat > .env.cloud << EOF
BRONZE_BACKEND=gcs
GCS_BUCKET=${SEAU}
GCS_PREFIX=bronze
GOOGLE_APPLICATION_CREDENTIALS=/secrets/gcp.json

DBT_TARGET=prod
GCP_PROJECT=${PROJET}
BQ_DATASET=${JEU}
BQ_LOCATION=${REGION}
EOF
```

Puis, dans `docker-compose.yml`, monter le dossier des clés et charger ce
fichier pour les services `consumer`, `airflow-scheduler` et
`airflow-webserver` :

```yaml
    env_file: [.env.cloud]
    volumes:
      - ./secrets:/secrets:ro
```

Relancer :

```bash
docker compose up -d --build consumer airflow-scheduler airflow-webserver
```

### Vérifier avant de charger quoi que ce soit

```bash
docker compose exec -w /opt/airflow/dbt airflow-scheduler \
  dbt debug --profiles-dir /opt/airflow/dbt --target prod
```

`dbt debug` teste la connexion, les droits et la région sans rien écrire.
S'il passe, le reste passera.

---

## 7. Ce qui n'a pas été déplacé, et pourquoi

| Composant | Équivalent managé | Coût mensuel | Décision |
|---|---|---|---|
| Airflow | Cloud Composer | ~300 $ | reste en local |
| Kafka | Pub/Sub ou Confluent Cloud | ~50 $ et plus | reste en local |
| PostgreSQL | Cloud SQL | ~30 $ | reste en local : c'est le système source simulé |

Cloud Composer facture un environnement Kubernetes en permanence, qu'il
tourne ou non. Pour un DAG qui s'exécute toutes les dix minutes, c'est
disproportionné - et surtout, ça n'apprend rien que le DAG local n'ait
déjà appris.

Pub/Sub remplacerait Kafka pour quelques euros, mais au prix d'une
réécriture du publisher et du consumer. Le choix de Kafka tenait justement
à sa présence partout ; le remplacer par un service propriétaire à Google
irait contre ce choix.

**Ce qu'il faut retenir pour un entretien :** savoir ce qu'on n'a pas
déployé, et pouvoir dire combien ça aurait coûté, vaut mieux que de tout
déployer sans regarder la facture.

---

## 8. Le coût réel

Mesuré sur le volume du projet (environ 18 événements par seconde).

| Poste | Volume mensuel | Coût |
|---|---|---|
| Cloud Storage (standard, Europe) | ~1,5 Go | ~0,03 $ |
| BigQuery - stockage actif | ~2 Go | ~0,04 $ |
| BigQuery - requêtes | ~50 Go lus | **0 $** (1 To gratuit par mois) |
| Opérations Cloud Storage | ~150 000 écritures | ~0,80 $ |
| **Total** | | **moins de 1 $ par mois** |

Le poste dominant n'est ni le stockage ni le calcul : ce sont les
**opérations d'écriture**. Le consumer écrit un fichier toutes les 2 000
lignes, soit environ 5 000 fichiers par mois. Écrire par lots plus gros
diviserait ce coût - au prix de la fraîcheur. C'est l'arbitrage classique
du stockage objet, et il se voit sur la facture avant de se voir ailleurs.

### Le garde-fou

`maximum_bytes_billed: 10 Go` est posé dans `dbt/profiles.yml`. Une requête
qui lirait davantage échoue au lieu de passer. Sur un entrepôt facturé à
l'octet lu, un `select *` mal placé dans un modèle se paie comptant.

Et une alerte de budget, qui prend trente secondes :

```bash
gcloud billing budgets create \
  --billing-account="$COMPTE_FACTURATION" \
  --display-name="Mercato" \
  --budget-amount=10USD \
  --threshold-rule=percent=0.5 \
  --threshold-rule=percent=0.9
```

---

## 9. Démonter

À faire dès que l'exercice est terminé. Un projet oublié continue de
facturer.

```bash
gcloud projects delete "$PROJET"
```

Supprimer le projet supprime tout : seau, jeu de données, compte de
service, droits. C'est plus sûr que de supprimer les ressources une par
une et d'en oublier une.

Puis, en local :

```bash
rm -f secrets/gcp.json .env.cloud
```

---

## 10. Ce que ce document deviendra

Chaque commande `gcloud` ci-dessus correspond à une ressource Terraform :

| Commande | Ressource |
|---|---|
| `gcloud projects create` | `google_project` |
| `gcloud services enable` | `google_project_service` |
| `gcloud storage buckets create` | `google_storage_bucket` |
| `buckets update --lifecycle-file` | bloc `lifecycle_rule` |
| `bq mk --dataset` | `google_bigquery_dataset` |
| `iam service-accounts create` | `google_service_account` |
| `add-iam-policy-binding` | `google_storage_bucket_iam_member`, etc. |

Une dizaine de ressources, deux jours de travail. La traduction est
maintenant mécanique, parce que la liste est connue et vérifiée - ce qui
n'était pas le cas avant d'avoir déployé une fois à la main.
