# Journal des decisions techniques

Une entree par choix structurant : le contexte, la decision, ce qu'elle coute.

## 2026-12-26 - Capture des changements par motif outbox

**Contexte.** Le projet a besoin de capter les creations, modifications et
suppressions de la boutique sans interroger les tables metier en continu.

**Decision.** Des triggers PostgreSQL ecrivent chaque changement dans une table
`outbox`. Le pipeline ne lit que cette table.

**Ce que ca coute.** Une ecriture supplementaire par transaction de la boutique.
Sur un systeme a fort trafic, le choix se discuterait.

**Alternative ecartee.** Debezium, plus proche de ce que font les equipes en
production, mais lourd a installer avant meme d'avoir une chaine qui tourne.
La migration est prevue une fois la chaine complete : elle est locale et ne
touche pas l'aval.

## 2026-12-26 - Terraform differe

**Decision.** L'infrastructure GCP sera deployee a la main en semaine 7, chaque
etape consignee dans `deploiement.md`.

**Pourquoi.** Decrire une infrastructure qu'on n'a jamais deployee revient a
coder a l'aveugle. Le document servira de base de traduction vers Terraform.

## 2026-12-27 - Garantie au-moins-une-fois, des deux cotes

**Decision.** Le transport ne cherche pas a garantir l'unicite. Publisher et
consumer ecrivent d'abord et avancent leur position ensuite ; chaque message
porte son `event_id`, unique et croissant, et le dedoublonnage se fera une
seule fois, a la modelisation.

**Pourquoi.** L'exactement-une-fois entre Postgres et Kafka demanderait une
transaction distribuee, pour un benefice nul : le dedoublonnage par cle est
trivial en SQL. On rend le traitement idempotent plutot que le transport
parfait - c'est le compromis courant en production.

**Ce que ca coute.** Des doublons possibles en bronze apres une coupure. La
couche bronze n'est donc pas une source de verite directe : il faut toujours
passer par la modelisation pour compter quoi que ce soit.

## 2026-12-27 - Cle de partition = table:pk

**Decision.** Chaque message est publie avec la cle `source_table:pk`.

**Pourquoi.** Kafka ne garantit l'ordre qu'a l'interieur d'une partition.
Avec cette cle, tous les changements d'une meme entite tombent dans la meme
partition et arrivent donc dans l'ordre ou ils se sont produits. Sans elle,
une commande pourrait etre vue `shipped` avant d'etre vue `paid`, et l'etat
final dependrait du hasard d'ordonnancement.

**Ce que ca coute.** Le parallelisme est limite par la repartition des cles :
une entite tres active concentre son trafic sur une seule partition.

## 2026-12-27 - Stockage objet : LocalStack a la place de MinIO

**Decision.** La couche bronze est ecrite via l'API S3, servie en local par
LocalStack.

**Pourquoi pas un disque local.** Developper contre un systeme de fichiers
donne du code qui casse au passage au cloud. pyarrow traite S3 et le disque
a travers la meme interface : le consumer ne sait pas lequel il utilise, et
le passage au vrai S3 en semaine 7 ne changera que des variables
d'environnement.

**Pourquoi pas MinIO.** Les images MinIO ne sont plus tirables depuis Docker
Hub (constate le 27/12/2026, `pull access denied`). LocalStack expose la meme
API S3 et se remplace par MinIO ou S3 sans toucher au code.

## 2026-12-27 - Entrepot : DuckDB

**Decision.** L'entrepot est un fichier DuckDB sur le volume partage.

**Pourquoi.** Rien a administrer, SQL analytique standard, et une logique
transposable a BigQuery en semaine 7 sans reecriture.

**Ce que ca coute.** Un seul ecrivain a la fois. Le DAG est donc en
`max_active_runs=1` : on serialise explicitement plutot que de decouvrir des
verrous en production.

## 2026-12-27 - Idempotence au niveau du fichier

**Decision.** Le DAG tient la liste des fichiers deja charges dans
`_loaded_files` et saute ceux qu'il connait. L'insertion ignore en plus les
`event_id` deja presents.

**Pourquoi deux filets.** Le premier rend les relances gratuites. Le second
absorbe le cas ou un meme evenement se retrouve dans deux fichiers
differents, ce qui arrive apres une coupure du consumer.

**Verifie.** Trois executions successives sur les memes fichiers :
92 636 lignes avant, 92 636 apres.

## 2026-12-27 - Base de metadonnees Airflow separee

**Decision.** Airflow a son propre PostgreSQL, distinct de celui de la
boutique.

**Pourquoi.** Les faire cohabiter ferait dependre le systeme de vente de
l'orchestrateur : une panne d'Airflow deviendrait une panne de la boutique.
L'outillage ne vit jamais dans le systeme source.

## 2026-12-27 - Historisation des clients en type 2

**Decision.** `silver_customer_history` conserve une ligne par version de
client, avec `valid_from`, `valid_to` et `is_current`. Les faits s'y
rattachent par la date de l'evenement, pas par la cle seule.

**Pourquoi.** Sans cela, le chiffre d'affaires par ville est calcule avec
l'adresse d'aujourd'hui. Une commande passee depuis Agadir par un client
installe depuis a Casablanca serait comptee a Casablanca. L'erreur est
silencieuse : aucun test technique ne la detecte, seul le metier s'en
apercoit, souvent trop tard.

**Ce que ca coute.** Une jointure sur intervalle au lieu d'une egalite, et
une dimension plus volumineuse. L'analyse `analyses/impact_historisation.sql`
chiffre l'ecart entre les deux approches sur les donnees du projet.

**Detail de mise en oeuvre.** Une nouvelle version n'est creee que si un
attribut suivi change reellement. Sans ce filtre, chaque `updated_at`
produirait une version et l'historique se remplirait de bruit.

## 2026-12-27 - Fenetre de stabilite avant transformation

**Decision.** `stg_events` ignore les evenements plus recents que
`cutoff_lag_seconds` (120 s par defaut).

**Pourquoi.** Le premier `dbt build` a echoue sur deux tests : 8 commandes
dont le montant ne correspondait pas a la somme de leurs lignes, et 2 lignes
rattachees a une commande absente. Toutes dataient des dernieres secondes
chargees.

Ce n'etait pas un bug de transformation. La boutique ecrit une commande,
puis ses lignes, puis son montant total ; le CDC capte chaque ecriture
separement. Couper le flux a un instant arbitraire revient a regarder une
transaction a moitie faite.

**Ce que ca coute.** Deux minutes de fraicheur. Le contrat de service
annonce 30 minutes : la marge est largement tenue.

**L'alternative ecartee.** Transporter l'identifiant de transaction depuis
PostgreSQL et ne transformer que les transactions completes. Plus juste,
nettement plus complexe, et inutile ici : la fenetre suffit.

---

## Semaine 5 - qualite et alertes

### Le contrat de service est ecrit a un seul endroit

Les seuils (30 minutes de fraicheur, 99,5 % de completude) vivent dans
`dbt_project.yml` sous forme de variables, et dans les variables
d'environnement du compose pour les scripts. Les tests, le controle et le
README les lisent ; personne ne les recopie.

Une promesse ecrite a trois endroits est une promesse qui diverge. Le jour
ou le seuil passe a 15 minutes, il change une fois.

### Deux mesures de fraicheur, et pas une

`dbt source freshness` mesure la date du dernier CHARGEMENT : il detecte un
flux arrete. Le test `assert_fraicheur_bout_en_bout` mesure l'age de la
donnee la plus recente SERVIE : il detecte un flux lent.

Un pipeline qui s'execute toutes les dix minutes en ne livrant que des
donnees d'il y a deux heures passe le premier controle et echoue au second.
C'est le cas qui compte, et c'est celui qu'on aurait rate avec une seule
mesure.

### Un controle qui regarde les deux extremites

Les tests dbt ne voient que l'entrepot. Ils ne peuvent pas savoir que la
boutique a produit 10 000 evenements qui ne sont jamais arrives : sur les
donnees presentes, tout est coherent.

`quality/sla.py` est le seul composant qui interroge la boutique ET
l'entrepot dans la meme mesure. C'est lui qui a trouve la perte decrite
dans docs/incidents.md, que trente-sept tests dbt verts n'avaient pas vue.

Il tient compte de la marge de `cutoff_lag_seconds` : comparer les deux
extremites sans elle ferait echouer le controle en permanence, pour une
raison qui n'est pas une panne.

### L'alerte sort par un seul endroit

`quality/alert.py` ecrit dans un journal et, si `ALERT_WEBHOOK_URL` est
defini, poste sur un webhook. Rien d'autre dans le projet ne sait comment
une alerte sort.

Brancher Slack ou PagerDuty sur un projet qui tourne sur un portable aurait
ete de la figuration. Laisser le point d'extension coute trois lignes, et
la demonstration reste honnete : on montre le mecanisme, pas une fausse
integration.

Le rappel d'echec est pose au niveau du DAG, pas tache par tache. Une
alerte posee tache par tache finit toujours par en oublier une, et c'est
celle-la qui tombe. Il ne part qu'apres la derniere tentative : alerter des
la premiere erreur transformerait un hoquet reseau en reveil nocturne.

### Le controle ne reessaie pas

`controle_sla` a `retries=0` alors que le reste du DAG a trois tentatives.
Si le contrat est rompu, il le sera encore dans une minute : reessayer ne
ferait que retarder l'alerte de trois minutes.

### La reconciliation emprunte le chemin normal

`quality/reconcile.py` republie les evenements manquants dans Kafka. Il
aurait ete plus rapide de les inserer directement dans l'entrepot - et
c'est exactement ce qu'il ne faut pas faire : un chemin de rattrapage qui
contourne la chaine est un chemin qu'on ne teste jamais, et qui ne marche
plus le jour ou on en a besoin.

Un plafond de 200 000 evenements l'arrete : une perte de cette ampleur se
regarde avant de se rattraper.

### Un modele qui garde une memoire

`ops_sla_historique` est le seul modele incremental du projet. Tous les
autres se reconstruisent entierement, ce qui est plus simple et plus sur.

Celui-la garde l'historique parce qu'une mesure instantanee dit si c'est
casse maintenant, alors que l'historique dit si ca se degrade depuis trois
jours. La premiere permet de reparer, la seconde d'eviter.

### Completude et fraicheur ne mesurent pas la meme chose

La premiere version du controle comparait l'outbox entier a l'entrepot.
Elle oscillait au rythme du DAG et passait au rouge en fonctionnement
normal - voir docs/incidents.md.

La completude compte desormais les **trous** sous le dernier `event_id`
que l'entrepot connait. Ce qui est au-dela n'est pas perdu, seulement en
route, et s'affiche sans alerter.

Un trou est une perte : rien ne le comblera tout seul, il faut republier.
Un retard se rattrape. Les confondre revient a traiter un incident et un
embouteillage de la meme facon - et a perdre la confiance dans l'alerte.

### Couper sur une transaction, pas sur une horloge

Chaque evenement porte `tx_id`, pose par PostgreSQL. `stg_events` s'arrete
avant la derniere transaction connue.

La marge de temps de la semaine 4 reduisait la probabilite d'incoherence
sans la supprimer : une coupure est tombee au milieu d'une transaction de
33 millisecondes (docs/incidents.md). Une coupure temporelle est toujours
arbitraire ; une frontiere de transaction ne l'est pas.

La marge est conservee pour lisser le bord du flux, pas pour la coherence.

### Le chargeur tolere l'evolution de schema

La couche bronze est immuable : les fichiers ecrits avant l'ajout d'une
colonne ne l'auront jamais. Le chargeur construit sa projection a partir
des colonnes reellement presentes dans chaque fichier.

Sans ca, ajouter une colonne rend tout l'historique illisible - et un
historique qu'on ne peut plus rejouer ne sert a rien.

---

## Semaine 6 - portabilite et deploiement

### Les modeles sont portables, pas dupliques

DuckDB et BigQuery parlent le meme SQL analytique a 90 %, et different
exactement la ou ca fait mal : extraction JSON, calculs de dates, agregats
statistiques, types numeriques.

Trois facons de traiter ca. Ecrire deux fois chaque modele : ils
divergeront. S'aligner sur le plus pauvre des deux : on perd des deux
cotes. Nommer les differences une seule fois : `dbt/macros/portabilite.sql`.

dbt fournit deja des macros inter-bases pour les cas courants
(`dbt.datediff`, `dbt.date_trunc`, `dbt.dateadd`, `dbt.hash`,
`dbt.type_string`). On les utilise telles quelles. Le fichier du projet ne
couvre que ce que dbt ne fournit pas : extraction JSON, mediane, centile,
type monetaire.

Du code qu'on n'ecrit pas est du code qu'on ne maintient pas.

### La mediane est approximative sur BigQuery, et c'est dit

BigQuery n'a pas d'agregat de mediane exact : `approx_quantiles` l'est par
construction. C'est acceptable ici parce que la mediane sert a surveiller
des latences, pas a produire un chiffre metier.

La difference est ecrite dans la macro plutot que cachee. Un chiffre
approximatif qu'on croit exact est pire qu'un chiffre approximatif qu'on
sait tel.

### La cle de substitution passe par dbt.hash

`md5()` renvoie du texte sur DuckDB et des octets bruts sur BigQuery.
Ecrire `md5(...)` directement aurait produit deux cles de formes
differentes selon l'entrepot - une cle de substitution qui change selon
l'environnement ne sert a rien.

### Un test de dialecte, parce que le SQL cloud n'est jamais execute en local

Les modeles se developpent sur DuckDB : le SQL destine a BigQuery n'est
jamais joue pendant le developpement, et une faute de dialecte ne se
decouvrirait qu'au deploiement.

`quality/test_portabilite.py` rend les variantes `bigquery__` des macros et
les fait analyser par un parseur de dialecte BigQuery. Il lit le vrai
fichier de macros - rien n'est recopie, donc rien ne peut diverger.

Il ne prouve pas que le resultat est juste. Il prouve qu'il est
syntaxiquement du BigQuery, ce qui elimine la famille d'erreurs la plus
probable et la plus betement couteuse.

### Partitionnement : une ligne de configuration, un ordre de grandeur

`fct_orders` est partitionnee par date de commande et clusterisee par
ville sur BigQuery, sans effet en local.

BigQuery facture les octets LUS. Une table de faits non partitionnee fait
payer l'integralite de l'historique a chaque question, y compris "le
chiffre d'affaires d'hier". C'est la difference entre une facture a
quelques centimes et une facture a quelques dizaines d'euros, pour le meme
resultat.

### Ce qui ne part pas dans le cloud

Airflow reste en local : Cloud Composer facture environ 300 $ par mois un
environnement Kubernetes permanent, pour un DAG qui tourne toutes les dix
minutes. Kafka reste en local : Pub/Sub couterait moins cher mais
imposerait de reecrire le publisher et le consumer, et de remplacer un
standard present partout par un service propre a un fournisseur.

Savoir ce qu'on n'a pas deploye, et pouvoir dire combien ca aurait coute,
vaut mieux que de tout deployer sans regarder la facture.

### Les droits au plus juste

Trois roles, chacun porte par la plus petite ressource possible :
`storage.objectAdmin` sur le seau, `bigquery.dataEditor` sur le jeu de
donnees, `bigquery.jobUser` sur le projet - ce dernier ne pouvant pas etre
plus etroit, une requete n'appartenant pas a un jeu de donnees.

Le reflexe du debutant est `roles/editor` sur le projet, "pour que ca
marche". Ca marche, et ca donne au pipeline le droit de supprimer la
configuration de facturation.

### Un garde-fou de facturation dans le profil

`maximum_bytes_billed: 10 Go`. Une requete qui lirait davantage echoue au
lieu de passer. Sur un entrepot facture a l'octet lu, un `select *` mal
place dans un modele se paie comptant - et on ne le decouvre qu'a la fin
du mois.

## Semaine 7 - integration continue

### Une integration continue qui transforme, sans rien installer

Le reflexe serait de monter la pile entiere dans la CI : PostgreSQL, Kafka,
un emulateur S3, Airflow. Plusieurs minutes de demarrage a chaque poussee,
pour verifier des transformations qui ne dependent d'aucun de ces services.

La CI charge a la place un echantillon fige de 771 lignes, extrait de
l'entrepot reel, et rejoue les treize modeles et leurs tests dessus en
quelques secondes. La source dbt change d'identifiant selon la cible :
`raw_events` en developpement, `raw_events_fixture` en integration. Les
modeles, eux, sont identiques.

Ce que ca ne couvre pas, et qu'il faut dire : la CI ne teste pas
l'ingestion. Elle teste la logique metier, qui est l'endroit ou les
regressions silencieuses se produisent. L'ingestion est couverte par le
controle de bout en bout, qui tourne contre un systeme vivant.

### Un echantillon choisi, pas pris au hasard

Un echantillon tire au hasard casse les tests de coherence : une commande
sans ses lignes, une ligne sans sa commande, une commande dont le client
n'a aucune version. L'extraction part donc de `fct_orders`, c'est-a-dire de
commandes deja resolues et deja coherentes, puis remonte vers tous leurs
evenements, l'historique complet de leurs clients et les deux derniers
etats de chaque produit.

L'echantillon est un fichier CSV versionne. Il se regenere avec
`extraire_echantillon.py` quand le modele change, et le `git diff` montre
alors exactement ce qui a bouge.

### Une transaction par action metier

Decouvert en construisant l'echantillon : le generateur ecrivait en
validation automatique, donc chaque ecriture formait sa propre transaction.
La coupure sur frontiere de transaction fonctionnait, mais elle n'avait
jamais rien eu a regrouper.

Corrige : une action metier - creer une commande avec ses lignes et son
montant - est maintenant une transaction unique. Les transactions
regroupent desormais jusqu'a dix ecritures, et la coupure fait enfin le
travail pour lequel elle a ete ecrite.

C'est un rappel utile : un mecanisme defensif qui n'a jamais ete sollicite
n'est pas un mecanisme eprouve.

### Un lanceur PowerShell a cote du Makefile

`make` n'est pas installe sur la machine de developpement. Toutes les
commandes donnees jusque-la etaient donc inutilisables telles quelles.
`mercato.ps1` reprend chaque cible du Makefile. Les deux sont maintenus
ensemble ; le Makefile reste la reference pour la CI et pour un poste Linux.

### La CI n'est pas encore active sur GitHub

Le fichier de workflow n'a pas ete pousse. GitHub refuse qu'un jeton sans
la portee `workflow` cree ou modifie un fichier dans `.github/workflows/`,
et cette portee n'a pas ete accordee.

Consequence a dire clairement : les quatre travaux decrits plus haut ont
tourne sur une machine de developpement, jamais sur un environnement
neuf. Tant que ce n'est pas le cas, "la CI passe" est une affirmation sur
mon poste, pas sur le depot.
