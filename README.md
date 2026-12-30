# Mercato

Une plateforme de données de bout en bout : les changements d'une boutique en
ligne sont captés à la source, transportés, historisés et servis aux analystes
en moins de trente minutes — avec un contrat de service vérifié à chaque
exécution.

Projet personnel d'Anas Benmoumen. Le code est en anglais, la documentation en
français.

---

## Le problème

Une base de production est optimisée pour écrire vite. Y lancer une requête
analytique ralentit les commandes des vrais clients, donc personne ne le fait.

La réponse habituelle est un export nocturne. Il règle le problème de charge et
en crée un autre : il ne voit que l'état du matin. Un client qui commande à
Agadir en octobre puis déménage à Casablanca en décembre fait apparaître sa
commande d'octobre à Casablanca. **Le chiffre est faux, et rien ne le signale.**

Mercato répond aux deux : la capture des changements (CDC) remplace l'export, et
l'historisation garde ce qui était vrai au moment de chaque commande.

---

## Architecture

```mermaid
flowchart TB
    PG[("<b>1 · La boutique</b><br/>PostgreSQL, 5 tables métier<br/>des triggers écrivent chaque écriture<br/>dans une table outbox")]
    TR["<b>2 · Transport</b><br/>publisher → Kafka → consumer<br/>clé = table:identifiant, livraison au moins une fois"]
    LAKE[("<b>3 · Bronze</b><br/>Parquet sur stockage objet<br/>S3 en local, Cloud Storage en production<br/>immuable, partitionné par table et par jour")]
    WH["<b>4 · Entrepôt</b><br/>DuckDB en local, BigQuery en production<br/>staging → silver → gold"]
    QA["<b>5 · Qualité</b><br/>37 tests dbt · contrôle du contrat<br/>fraîcheur &lt; 30 min, complétude &gt; 99,5 %"]
    REC["Réconciliation<br/>republie les trous"]
    ALERT["Alertes<br/>journal et webhook"]
    AF{{"Airflow<br/>orchestration, reprises, rattrapage"}}

    PG --> TR --> LAKE --> WH --> QA --> ALERT
    QA -.->|trous détectés| REC
    REC -.->|republie| TR
    PG -.->|comparaison| QA
    AF -.-> WH
    AF -.-> QA
```

| Étage | Ce qui s'y passe | Pourquoi ainsi |
|---|---|---|
| **1 · Boutique** | Des triggers PostgreSQL écrivent chaque `INSERT`, `UPDATE` et `DELETE` dans une table `outbox`, avec l'état avant, l'état après et le `tx_id` | Le motif outbox est un patron reconnu en production, compréhensible de bout en bout et migrable vers Debezium sans toucher à l'aval |
| **2 · Transport** | Le publisher lit l'outbox et pousse dans Kafka ; le consumer écrit par lots. Clé de partition `table:identifiant` | L'ordre est garanti par entité, ce qui suffit : deux commandes différentes n'ont pas besoin d'être ordonnées entre elles |
| **3 · Bronze** | Parquet immuable sur stockage objet, partitionné par table et par jour | Append-only : on peut toujours tout recalculer. L'API S3 est la même en local et en production |
| **4 · Entrepôt** | `staging` dédoublonne et coupe sur frontière de transaction, `silver` historise, `gold` sert faits et dimensions | Un seul jeu de modèles pour DuckDB et BigQuery, les différences de dialecte étant isolées dans quatre macros |
| **5 · Qualité** | 37 tests dbt plus un contrôle qui compare la boutique à l'entrepôt, et une réconciliation qui republie les trous | Un test dbt vérifie la cohérence de ce qui est présent ; seul un contrôle regardant les deux extrémités voit ce qui manque |

### La garantie de livraison

**Au moins une fois.** On écrit d'abord, on avance la position ensuite — des deux
côtés. Des doublons sont possibles, jamais des pertes, et le dédoublonnage se
fait une seule fois, à la modélisation. C'est le compromis standard : on rend le
traitement idempotent plutôt que le transport parfait.

### La coupure sur frontière de transaction

Le CDC livre des **écritures**, pas des transactions. Couper les transformations
à un instant arbitraire revient à regarder une transaction à moitié faite — une
commande sans ses lignes, un montant qui ne colle pas.

Chaque événement porte donc le `tx_id` posé par PostgreSQL, et `stg_events`
s'arrête avant la dernière transaction connue. La coupure n'est pas une horloge,
c'est une frontière de transaction.

---

## Démarrage

Prérequis : **Docker**. Rien d'autre à installer.

```bash
git clone https://github.com/Anasbnm1/mercato.git
cd mercato
make up
```

Sous Windows, `make` n'étant pas installé par défaut, `mercato.ps1` expose les
mêmes cibles :

```powershell
.\mercato.ps1 up
```

Compter quelques minutes au premier lancement : neuf conteneurs, dont trois pour
Airflow. La boutique commence à produire du trafic immédiatement ; le DAG charge
l'entrepôt toutes les dix minutes.

| Service | Où | Accès |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL (boutique) | `localhost:5432` | `mercato` / `mercato` |
| Stockage objet (API S3) | http://localhost:4566 | `test` / `test` |
| Kafka (depuis l'hôte) | `localhost:29092` | — |

### Les commandes

| Commande | Ce qu'elle fait |
|---|---|
| `make up` / `make down` | Démarre, arrête en gardant les données |
| `make reset` | Efface tout et repart de zéro |
| `make stats` | État de la boutique et contenu de l'outbox |
| `make psql` | Shell SQL sur la boutique |
| `make dag` | Déclenche un chargement sans attendre |
| `make warehouse` | État de l'entrepôt |
| `make dbt` / `make dbt-test` | Construit les modèles, lance les tests |
| `make gold` | Inventaire des tables servies |
| `make sla` | Vérifie le contrat de service de bout en bout |
| `make latence` | Latence par étape, médiane et p95 |
| `make repare` | Republie les événements manquants depuis l'outbox |
| `make chaos` | Coupe brutalement Kafka et le consumer, puis redémarre |
| `make panne` | Coupe le publisher, pour voir l'alerte partir |
| `make ci` | Rejoue l'intégration continue en local |

---

## Le contrat de service

| Engagement | Seuil | Vérifié par |
|---|---|---|
| Fraîcheur | données servies à moins de **30 min** | `quality/sla.py`, à chaque exécution du DAG |
| Complétude | plus de **99,5 %** des changements arrivés | comparaison outbox ↔ entrepôt |
| Unicité | une ligne par entité et par version | tests dbt |
| Cohérence | montant d'une commande = somme de ses lignes | test dbt singulier |

Complétude et fraîcheur ne mesurent pas la même chose, et les confondre rend
l'indicateur inutile. La complétude compte les **trous** sous le dernier
événement connu de l'entrepôt ; la fraîcheur mesure le **retard**. Un retard se
rattrape seul, une perte jamais.

Quand le contrat est rompu, une alerte part (journal horodaté, et webhook si
`ALERT_WEBHOOK_URL` est défini) et `quality/reconcile.py` republie les
événements manquants dans Kafka depuis la source de vérité.

---

## Le modèle de données

**Source** — cinq tables : `customers`, `products`, `orders`, `order_items`,
`inventory`. Volontairement réduit : cinq tables suffisent à poser tous les
problèmes intéressants, et le modèle se comprend en trente secondes.

**Couche gold** — ce qui est servi aux analystes :

| Table | Contenu |
|---|---|
| `dim_customer` | Client, avec l'historisation de ses adresses |
| `dim_product` | Catalogue |
| `fct_orders` | Une ligne par commande, état final et dates clés |
| `fct_order_items` | Le détail des lignes |
| `agg_daily_sales` | Chiffre d'affaires, volume, panier moyen par jour et par ville |
| `agg_order_funnel` | Taux de passage entre statuts, taux d'annulation |

**Couche ops** — `ops_latence_par_etape` et `ops_sla_historique` : la santé du
pipeline modélisée comme le reste, plutôt que lue dans des journaux.

### L'historisation, et pourquoi elle n'est pas un ornement

`dim_customer` est une dimension à variation lente : une nouvelle version à
chaque changement d'adresse, avec ses bornes de validité. Une commande est
rattachée à la version valide **au moment de la commande**.

Sans cela, le chiffre d'affaires par ville est faux — mesuré jusqu'à **11,2 %
d'écart** sur une ville dans ce jeu de données. L'écart se recalcule avec
`dbt/analyses/impact_historisation.sql`.

---

## Résultats mesurés

| Mesure | Valeur |
|---|---|
| Modèles dbt | 13, dont 2 d'exploitation |
| Tests dbt | 37 (`dbt build` : 51 PASS, 0 ERROR) |
| Latence médiane boutique → entrepôt | 223 s, dont 183 s d'attente du DAG |
| Complétude relevée | 99,99 % |
| Deux coupures brutales (`SIGKILL` consumer puis broker) | 51 752 événements attendus, 51 752 arrivés, zéro perte |
| Topic Kafka effacé par erreur | 92 636 événements republiés depuis l'outbox, zéro perte |
| Événements perdus par un stockage en mémoire, puis récupérés | 11 338 |
| Rétablissement après panne provoquée, sans intervention | 7 min 45 |
| Coût estimé sur Google Cloud | moins de 1 $ / mois |

Le détail daté est dans [docs/mesures.md](docs/mesures.md), les pannes traversées
dans [docs/incidents.md](docs/incidents.md).

---

## Ce qui n'est pas fait, et pourquoi

| Non fait | Raison |
|---|---|
| **Debezium** | Le motif outbox donne le même comportement et se comprend entièrement. La migration est prévue maintenant que la chaîne est complète ; elle ne touchera que l'étage 1 |
| **Terraform** | Décrire une infrastructure qu'on n'a jamais déployée à la main, c'est automatiser ce qu'on ne comprend pas. [docs/deploiement.md](docs/deploiement.md) donne les commandes `gcloud` une par une — c'est le brouillon exact du futur fichier Terraform |
| **Déploiement GCP exécuté** | La portabilité est faite et vérifiée, le déploiement documenté. Il demande un compte Google Cloud ; `make cloud-debug` valide connexion, droits et région avant la première écriture |
| **Airflow dans le cloud** | Cloud Composer facture environ 300 $/mois un Kubernetes permanent, pour un DAG qui tourne toutes les dix minutes |
| **CI active sur GitHub** | Le fichier `.github/workflows/ci.yml` existe et passe en local, mais pousser un fichier de workflow demande d'élargir les droits du jeton. Tant qu'elle n'a pas tourné sur un environnement neuf, « la CI passe » ne dit rien de plus que « elle passe sur ma machine » |

---

## Structure du dépôt

```text
mercato/
├── docker-compose.yml       # toute la pile
├── Makefile / mercato.ps1   # les mêmes cibles, deux systèmes
├── sql/                     # schéma de la boutique et triggers outbox
├── generator/               # la boutique simulée
├── ingestion/
│   ├── publisher.py         # outbox → Kafka
│   └── consumer.py          # Kafka → Parquet
├── airflow/dags/            # chargement bronze → entrepôt
├── dbt/
│   ├── models/staging/      # dédoublonnage, coupure transactionnelle
│   ├── models/silver/       # état courant, historisation
│   ├── models/gold/         # faits et dimensions
│   ├── models/ops/          # santé du pipeline
│   ├── macros/portabilite.sql
│   ├── tests/               # tests singuliers
│   └── seeds/               # échantillon figé pour l'intégration continue
├── quality/
│   ├── sla.py               # contrôle du contrat de bout en bout
│   ├── reconcile.py         # republication des trous
│   └── alert.py             # point de sortie unique des alertes
└── docs/
    ├── decisions.md         # un arbitrage par section, avec son coût
    ├── incidents.md         # les pannes et leur résolution
    ├── mesures.md           # les chiffres, datés
    └── deploiement.md       # le déploiement GCP, commande par commande
```

Le dossier `docs/` n'est pas de la décoration : c'est là que les décisions, les
pannes et les chiffres sont consignés au fil de l'eau.
