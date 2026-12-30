# Mesures

Les chiffres du projet, releves au fil de l'eau et dates.

| Date | Mesure | Valeur |
|---|---|---|
| 2026-12-27 | Evenements transportes de bout en bout | 51 752 |
| 2026-12-27 | Completude apres deux coupures brutales | 100 % (0 perte) |
| 2026-12-27 | Doublons observes | 0 |
| 2026-12-27 | Fichiers Parquet en bronze | 130 |
| 2026-12-27 | Debit du generateur (SPEED=20) | ~17 evenements/s |
| 2026-12-27 | Partitions du topic `mercato.changes` | 3 |
| 2026-12-27 | Evenements charges dans l'entrepot | 92 636 |
| 2026-12-27 | Doublons dans `raw_events` | 0 |
| 2026-12-27 | Fichiers Parquet charges | 237 |
| 2026-12-27 | Executions repetees du DAG sans effet | 3 |
| 2026-12-27 | Duree d'une execution du DAG (237 fichiers) | ~6 s |
| 2026-12-27 | Modeles dbt (staging + silver + gold) | 11 |
| 2026-12-27 | Tests de qualite dbt | 31 |
| 2026-12-27 | Resultat du `dbt build` | 42 PASS, 0 ERROR |
| 2026-12-27 | Versions de clients historisees | 3 014 pour 2 029 clients |
| 2026-12-27 | Clients ayant plus d'une version | 706 |
| 2026-12-27 | Ecart max entre CA historise et CA naif | 11,2 % (Rabat) |
| 2026-12-27 | Duree d'un `dbt build` complet | ~10 s |
| 2026-12-27 | Fenetre de stabilite avant transformation | 120 s |

## Semaine 5 - qualite et alertes

| Mesure | Valeur |
|---|---|
| Evenements dans la boutique | 309 000 et plus |
| Trous dans l'entrepot | 0 |
| Fraicheur en regime normal | 3 a 12 min (seuil 30 min) |
| Latence mediane boutique -> entrepot | 223 s, dont 183 s d'attente du DAG |
| Modeles dbt | 13 (dont 2 d'exploitation) |
| Tests dbt | 37 |
| Resultat `dbt build` | 50 PASS, 0 ERROR, trois fois de suite |
| Evenements perdus puis recuperes | 11 338 |
| Detection de la panne provoquee | fraicheur, avertissement a 15 min, rupture a 30 min |
| Temps de retablissement sans intervention | 7 min 45 |

La latence mediane de 211 s se decompose dans `ops_latence_par_etape` :
l'essentiel est l'attente du prochain passage du DAG, qui tourne toutes les
dix minutes. Ce n'est pas un ralentissement, c'est le rythme choisi.

## Semaine 6 - portabilite et cloud

| Mesure | Valeur |
|---|---|
| Fonctions SQL non portables trouvees | 35 (16 JSON, 8 ecarts de dates, 6 medianes, 3 troncatures, 2 md5) |
| Macros de portabilite ecrites | 4 (le reste vient de dbt) |
| Modeles modifies | 11 |
| Modeles dupliques | 0 |
| `dbt build` apres portabilite | 50 PASS, 0 ERROR |
| Macros validees comme BigQuery | 4 / 4 |
| Cout GCP estime | moins de 1 $ par mois |
| Poste de cout dominant | les ecritures d'objets, pas le stockage ni le calcul |
| Composants laisses en local | Airflow (~300 $/mois evites), Kafka, PostgreSQL |

Le deploiement lui-meme n'a pas ete execute : il demande un compte Google
Cloud. `docs/deploiement.md` est ecrit pour etre rejoue commande par
commande, et `make cloud-debug` verifie connexion, droits et region avant
le premier chargement.

## Semaine 7 - integration continue

| Mesure | Valeur |
|---|---|
| Lignes de l'echantillon fige | 771 (~340 Ko) |
| Commandes resolues dans l'echantillon | 120 |
| `dbt build` sur l'echantillon en CI | 50 PASS, 0 ERROR |
| `dbt build` complet en local | 51 PASS, 0 ERROR |
| Travaux de la CI | 4 (lint, transformations, portabilite, composition) |
| Services necessaires a la CI | 0 |
| Problemes de style trouves puis corriges | 19 |
| Taille des transactions apres correction | 1 a 10 ecritures (1 auparavant) |
| Completude au moment de la mesure | 99,991 % (47 trous sur 539 784) |
| Fraicheur au moment de la mesure | 6,0 min |

Les 47 trous sont un reliquat d'un arret de la pile : la couche bronze est
en memoire en local. `reconcile.py` les republie ; le contrat reste tenu,
le seuil etant de 99,5 %.
