# Mercato — document de cadrage

**Plateforme de données e-commerce, de la capture des changements au tableau de bord.**

Projet personnel · Anas Benmoumen · démarrage décembre 2026 · durée visée 8 semaines

> Ce document est le cadrage du projet. Il a vocation à devenir le `README.md`
> du dépôt `mercato`, enrichi au fil des semaines des chiffres réellement mesurés.

---

## 0. Demarrage rapide

```bash
make up      # demarre PostgreSQL et le generateur de trafic
make logs    # suit l'activite de la boutique
make stats   # etat de la boutique et contenu de l'outbox
make psql    # shell SQL
make down    # arrete tout, garde les donnees
make reset   # efface tout et repart de zero
```

Prerequis : Docker. Rien d'autre a installer.

Sans `make` (Windows sans outils Unix), les equivalents directs :

```bash
docker compose up -d --build
docker compose logs -f generator
docker compose exec postgres psql -U mercato -d shop
docker compose down
```

Commandes supplementaires :

```bash
make verify  # compare l'outbox a la couche bronze : completude de la chaine
make topic   # etat du topic Kafka
make chaos   # coupe brutalement Kafka et le consumer, puis redemarre
```

**Etat d'avancement : semaines 1 a 7 terminees.**

| Etage | Etat |
|---|---|
| Boutique PostgreSQL + triggers outbox | fait |
| Publisher outbox -> Kafka | fait |
| Consumer Kafka -> Parquet sur stockage objet (S3) | fait |
| Airflow : chargement bronze -> entrepot DuckDB | fait |
| dbt : staging, silver, gold, historisation | fait |
| Tests de qualite dbt | fait (37 tests, 50 PASS) |
| Contrat de service, alertes, reconciliation | fait |
| Portabilite BigQuery et runbook de deploiement | fait |
| CI GitHub Actions (4 travaux, sans aucun service) | fait |
| Etude de cas publiee sur le portfolio | fait |
| Deploiement GCP execute | demande un compte Google Cloud |
| Migration de l'outbox vers Debezium | prevue |
| Infrastructure decrite en Terraform | prevue |

Interfaces :

| Quoi | Ou |
|---|---|
| Airflow | http://localhost:8080 - `admin` / `admin` |
| Stockage objet (API S3) | http://localhost:4566 |
| Kafka (depuis la machine hote) | `localhost:29092` |
| PostgreSQL de la boutique | `localhost:5432` - `mercato` / `mercato` |

Resultats mesures le 27 decembre 2026 :

- **Transport.** Deux coupures brutales (`SIGKILL` sur le consumer puis sur
  le broker) : 51 752 evenements dans l'outbox, 51 752 en bronze, zero perte.
- **Rattrapage.** Une erreur de configuration a efface le topic Kafka. La
  table `outbox` a permis de tout republier : 92 636 evenements restaures,
  zero perte. Le recit est dans [docs/incidents.md](docs/incidents.md).
- **Idempotence.** Trois executions successives du DAG sur les memes
  fichiers : 92 636 lignes avant, 92 636 apres.
- **Qualite.** `dbt build` : 11 modeles, 31 tests, 42 PASS / 0 ERROR.
- **Historisation.** 3 014 versions pour 2 029 clients, dont 706 ayant
  demenage ou change de coordonnees. Calculer le chiffre d'affaires par
  ville avec l'adresse actuelle au lieu de celle du jour de la commande
  fausse le resultat **jusqu'a 11,2 %** sur une ville
  (`analyses/impact_historisation.sql`).

---

## 1. Le problème

Une boutique en ligne enregistre ses ventes dans une base de données transactionnelle.
Cette base est optimisée pour une seule chose : écrire vite et de façon fiable. Elle
n'est pas faite pour répondre à des questions d'analyse — « quel est le panier moyen
par ville ce trimestre ? », « quel pourcentage de commandes est annulé après
paiement ? ». Ces requêtes sont lourdes, et les exécuter sur la base de production
ralentit le service client.

Il faut donc une copie, ailleurs, dans un entrepôt conçu pour l'analyse.

La façon naïve de faire cette copie consiste à tout réexporter chaque nuit. Trois
défauts : c'est lourd, les données ont toujours un jour de retard, et surtout on perd
l'information de ce qui a changé — une commande créée puis annulée dans la même
journée passe inaperçue.

**Mercato construit l'alternative** : capter chaque changement au moment où il se
produit, le transporter de façon fiable, le modéliser, et le servir avec une garantie
de fraîcheur affichée.

---

## 2. Objectifs

### Objectif technique

Construire une chaîne de données complète et reproductible, qui se lance d'une seule
commande, et qui traite correctement les cas que les projets d'apprentissage évitent
habituellement : les modifications, les suppressions, l'historisation, les reprises
après panne et les rattrapages.

### Objectif personnel

Ce projet existe pour combler trois lacunes identifiées :

| Lacune | Comblée par |
|---|---|
| Aucun code public | Ce dépôt est le premier, documenté et déployable |
| Aucune expérience cloud | Portabilité BigQuery faite, déploiement documenté commande par commande |
| Airflow et dbt jamais mis en œuvre | Orchestration et modélisation au cœur du projet |

### Ce que le projet n'est pas

Ce n'est pas un projet d'analyse e-commerce. Les données sont synthétiques et les
indicateurs produits n'ont aucune valeur métier en eux-mêmes. **Le livrable est la
chaîne, pas la conclusion.** Ce point est assumé et affiché.

---

## 3. Architecture

```mermaid
flowchart TB
    subgraph src["① La boutique — système opérationnel"]
        GEN["Générateur de trafic<br/>(Python)"]
        PG[("PostgreSQL<br/>5 tables métier")]
        OBX[("Table outbox<br/>alimentée par triggers")]
        GEN -->|"INSERT / UPDATE / DELETE"| PG
        PG -.->|"triggers"| OBX
    end

    subgraph transport["② Transport des changements"]
        PUB["Publisher<br/>(lit l'outbox, marque l'avancement)"]
        KAF[("Kafka<br/>topic mercato.changes")]
        CONS["Consumer<br/>(écrit par lots)"]
        PUB --> KAF --> CONS
    end

    subgraph storage["③ Stockage brut — bronze"]
        LAKE[("Parquet sur MinIO<br/>partitionné table/dt=<br/>append-only")]
    end

    subgraph warehouse["④ Entrepôt et modélisation"]
        WH[("DuckDB en local<br/>BigQuery en cloud")]
        SILVER["dbt · silver<br/>nettoyé, dédoublonné, historisé"]
        GOLD["dbt · gold<br/>indicateurs métier"]
        WH --> SILVER --> GOLD
    end

    subgraph serve["⑤ Restitution et surveillance"]
        BI["Tableau de bord"]
        QA["Tests dbt<br/>fraîcheur · unicité · cohérence"]
        ALERT["Alertes"]
    end

    AF{{"Airflow<br/>orchestration, reprises, backfill"}}

    OBX --> PUB
    CONS --> LAKE
    LAKE --> WH
    GOLD --> BI
    GOLD --> QA --> ALERT
    AF -.->|"pilote"| CONS
    AF -.->|"pilote"| WH
    AF -.->|"pilote"| SILVER
    AF -.->|"pilote"| QA
```

### Lecture du schéma, étage par étage

**① La boutique.** Un générateur Python simule une activité commerciale réaliste :
commandes créées à un rythme irrégulier, statuts qui évoluent (`pending` → `paid` →
`shipped`), annulations, clients qui déménagent, stocks qui baissent. Des triggers
PostgreSQL écrivent chaque changement dans une table `outbox` — quelle table, quelle
opération, l'ancienne et la nouvelle valeur, l'horodatage.

**② Le transport.** Un publisher lit l'outbox dans l'ordre et pousse les changements
dans Kafka, en mémorisant sa position. Kafka sert de tampon : si l'aval tombe, rien
n'est perdu, tout attend et repart. Un consumer écrit les messages par lots.

**③ Le stockage brut.** Les changements sont écrits en Parquet, partitionnés par table
et par date. Cette couche est **immuable** : on n'y modifie jamais rien, on ne fait
qu'ajouter. C'est le filet de sécurité qui rend tous les rattrapages possibles.

**④ L'entrepôt.** Les fichiers bruts sont chargés dans l'entrepôt, puis dbt les
transforme en deux temps : *silver* (une ligne propre et dédoublonnée par entité, avec
historisation des changements) et *gold* (les tables que consomme un analyste).

**⑤ La restitution.** Un tableau de bord lit la couche gold. En parallèle, des tests de
qualité tournent à chaque exécution et déclenchent une alerte en cas de dérive.

**Airflow** traverse tout le schéma : il déclenche chaque étape, gère les
réessais, les dépendances et les rattrapages.

---

## 4. Les quatre difficultés qui font la valeur du projet

Ce sont elles qu'il faut traiter explicitement, et raconter dans l'étude de cas.

### 4.1 Les modifications et les suppressions

Un flux d'insertions est facile : on ajoute. Un flux de changements oblige à répondre à
« que faire quand la même entité arrive trois fois ? ». Le traitement doit être
**idempotent** : rejouer deux fois le même lot ne doit pas changer le résultat.

### 4.2 L'historisation

Un client commande en octobre depuis Agadir, déménage à Casablanca en décembre. En
janvier, on demande le chiffre d'affaires d'Agadir en octobre.

Une copie naïve répond Casablanca — c'est faux. L'entrepôt doit conserver l'adresse
**telle qu'elle était au moment de la commande**. C'est une dimension à historisation
lente, et c'est le problème le plus instructif du projet.

### 4.3 Le chargement initial

Au premier démarrage, la boutique contient déjà des données. Il faut les charger sans
bloquer la base et sans dupliquer les changements qui arrivent pendant ce chargement.

### 4.4 Le rattrapage

Un bug de transformation est découvert après trois semaines. Il faut recalculer
l'historique à partir de la couche bronze, sans toucher à la source et sans interrompre
le flux courant.

---

## 5. Contrat de service

Affiché dans le README et vérifié automatiquement — c'est ce qui distingue une
plateforme d'un script.

| Engagement | Seuil | Vérification | Commande |
|---|---|---|---|
| Fraîcheur des données servies | < 30 minutes | test singulier `assert_fraicheur_bout_en_bout` | `make dbt-test` |
| Fraîcheur de l'ingestion | < 15 min (alerte) | `dbt source freshness` | `make fraicheur` |
| Complétude de bout en bout | > 99,5 % | `quality/sla.py` — trous sous le dernier événement connu | `make sla` |
| Volume horaire | > 40 % de la médiane | test singulier `assert_volume_non_effondre` | `make dbt-test` |
| Unicité des clés | 100 % | tests dbt `unique` et `not_null` | `make dbt-test` |
| Cohérence des montants | écart nul | total des lignes = total commande | `make dbt-test` |

Les seuils sont écrits **une seule fois**, dans `dbt/dbt_project.yml` et dans les
variables d'environnement du `docker-compose.yml`. Les tests, le script de contrôle
et ce tableau les lisent ; personne ne les recopie.

### Pourquoi deux mesures de fraîcheur

`dbt source freshness` mesure la date du dernier **chargement** : il détecte un flux
arrêté. Le test de bout en bout mesure l'âge de la donnée la plus récente
**servie** : il détecte un flux lent.

Un pipeline qui s'exécute toutes les dix minutes en ne livrant que des données
d'il y a deux heures passe le premier contrôle et échoue au second. C'est le cas
qui compte.

### Complétude et fraîcheur ne mesurent pas la même chose

| Question | Mesure | Gravité |
|---|---|---|
| L'entrepôt a-t-il des **trous** ? | complétude | une perte : rien ne la comblera seule |
| L'entrepôt est-il **en retard** ? | fraîcheur | un retard : il se rattrape |

La première version du contrôle confondait les deux et passait au rouge
trois fois par heure en fonctionnement normal. Un indicateur qui crie au
loup est pire que pas d'indicateur — voir `docs/incidents.md`.

### Pourquoi un contrôle hors de dbt

Les tests dbt ne voient que l'entrepôt. Ils ne peuvent pas savoir que la boutique
a produit 10 000 changements qui ne sont jamais arrivés : sur les données présentes,
tout est cohérent.

`quality/sla.py` est le seul composant qui interroge la boutique **et** l'entrepôt
dans la même mesure. C'est lui qui a trouvé une perte de 11 338 événements que
trente-sept tests dbt verts n'avaient pas vue — voir `docs/incidents.md`.

### Quand le contrat est rompu

L'alerte sort par `quality/alert.py` : journal horodaté dans `/data/alerts.log`
(`make alertes`) et, si `ALERT_WEBHOOK_URL` est défini, un POST JSON. C'est le seul
endroit du projet qui sait comment une alerte sort — brancher un vrai service de
notification est un changement d'une variable.

Un rappel d'échec est posé au niveau du DAG, pas tâche par tâche, et ne part
qu'après la dernière tentative.

### Réparation

`quality/reconcile.py` compare les `event_id` de l'outbox à ceux de l'entrepôt et
republie les manquants **dans Kafka** — pas directement dans l'entrepôt. Un chemin
de rattrapage qui contourne la chaîne est un chemin qu'on ne teste jamais.

Les incidents réellement survenus sont consignés dans `docs/incidents.md`, avec
leur cause, leur mesure et ce qu'ils ont changé dans le code.

---

## 6. Décisions techniques

| Décision | Choix retenu | Pourquoi | Alternative écartée |
|---|---|---|---|
| Capture des changements | Triggers + table outbox | Rien à installer, code entièrement compris, motif reconnu en production | Debezium — plus proche de l'industrie, mais lourd à mettre en place ; **migration prévue une fois la chaîne complète** |
| Transport | Kafka | Découple la source de l'aval, tampon en cas de panne | Écriture directe — simple mais fragile |
| Stockage brut | Parquet sur stockage objet | Format colonne standard ; émulateur S3 en local, Cloud Storage en production, même code | Tout garder en base — coûteux et peu réaliste |
| Entrepôt | DuckDB puis BigQuery | Développement gratuit en local ; les différences de dialecte sont nommées une fois dans `dbt/macros/portabilite.sql` | BigQuery d'emblée — coût et friction dès le premier jour |
| Infrastructure cloud | Déploiement manuel documenté | Comprendre avant d'automatiser | Terraform — **différé**, voir §9 |

---

## 7. Modèle de données

### Source — 5 tables

`customers` · `products` · `orders` · `order_items` · `inventory`

Volontairement réduit : cinq tables suffisent à poser tous les problèmes ci-dessus, et
le lecteur comprend le modèle en trente secondes.

### Couche gold — ce qui est servi

- `dim_customer` — client avec historisation des adresses
- `dim_product`
- `fct_orders` — une ligne par commande, avec l'état final et les dates clés
- `fct_order_items`
- `agg_daily_sales` — chiffre d'affaires, volume, panier moyen par jour et par ville
- `agg_order_funnel` — taux de passage entre statuts, taux d'annulation

---

## 8. Plan sur 8 semaines

| Semaine | Construction | Critère de réussite |
|---|---|---|
| 1 | Schéma PostgreSQL, générateur de trafic, triggers outbox | La boutique vit une heure sans planter, les requêtes SQL donnent des courbes plausibles |
| 2 | Kafka, publisher, consumer | Une modification faite à la main apparaît dans Kafka en moins d'une seconde |
| 3 | Écriture Parquet, `docker compose up` complet | Un inconnu clone le dépôt et a la chaîne qui tourne en 5 minutes |
| 4 | Airflow : chargement bronze → entrepôt | Un service coupé en plein run, le DAG réessaie et rattrape |
| 5 | dbt : silver et gold, historisation | « Combien vendu à Agadir en octobre » donne la bonne réponse |
| 6 | Contrat de service, alertes, réconciliation | Le publisher est coupé, le contrôle vire au rouge, l'alerte part, la chaîne rattrape seule |
| 7 | Portabilité BigQuery, déploiement GCP documenté | `docs/deploiement.md` se rejoue commande par commande, `make cloud-debug` valide la connexion |
| 8 | CI GitHub Actions, README, schéma, étude de cas | La CI passe au vert sans démarrer un seul service, le dépôt se lit sans explication orale |

**Jalon critique : la semaine 3.** Tant que le projet ne se lance pas d'une commande,
il n'existe pas pour un lecteur extérieur.

---

## 9. Ce qui n'est pas fait, et pourquoi

Section assumée, à reprendre telle quelle dans l'étude de cas du portfolio.

**Pas de Terraform.** L'infrastructure GCP est déployée à la main et documentée étape
par étape. C'est reproductible par un humain, pas par une machine : recréer
l'environnement prend vingt minutes et dépend de mes notes. La traduction en Terraform
est la suite logique, maintenant que je sais exactement ce qu'il y a à décrire.

**Pas de Debezium.** La capture passe par des triggers et une table outbox. Le motif
est valide et utilisé en production, mais il ajoute une écriture à chaque transaction
de la source — ce qui se discuterait sur un système à fort trafic. La migration vers
Debezium est prévue une fois la chaîne stabilisée ; elle est locale et ne touche pas
l'aval.

**Données synthétiques.** Les indicateurs produits ne décrivent aucune réalité
commerciale. Le générateur fait partie du projet, et c'est la chaîne qui est évaluée.

**Pas de streaming temps réel au sens strict.** Le transport est continu, mais la
transformation est planifiée. Une version Spark Structured Streaming ou Flink serait un
projet différent, pas une amélioration de celui-ci.

---

## 10. Chiffres à mesurer

À relever au fil de l'eau, pas à la fin — ils constituent l'étude de cas.

- Nombre d'événements de changement ingérés
- Latence médiane entre l'écriture dans la boutique et la disponibilité en gold
- Nombre de modèles dbt et de tests de qualité
- Coût GCP mensuel réel
- Temps entre `git clone` et tableau de bord fonctionnel

---

## 11. Structure du dépôt

```text
mercato/
├── README.md                  # ce document, enrichi des chiffres mesurés
├── docker-compose.yml         # postgres, kafka, minio, airflow
├── Makefile                   # make up / make seed / make test
├── generator/                 # la boutique simulée
├── sql/                       # schéma source et triggers outbox
├── ingestion/
│   ├── publisher.py           # outbox → kafka
│   └── consumer.py            # kafka → parquet
├── airflow/dags/
├── dbt/
│   ├── models/bronze/
│   ├── models/silver/
│   └── models/gold/
├── dashboard/
└── docs/
    ├── architecture.md
    ├── decisions.md           # une entrée par choix technique
    ├── deploiement.md         # les étapes GCP, rejouables
    ├── incidents.md           # les pannes et leur résolution
    └── mesures.md             # les chiffres, datés
```

Le dossier `docs/` n'est pas de la décoration : il se remplit chaque semaine et c'est à
partir de lui que l'étude de cas du portfolio s'écrira.
