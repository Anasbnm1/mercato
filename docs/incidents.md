# Incidents

Les pannes rencontrees ou provoquees, et leur resolution.

Format : date, ce qui s'est passe, comment je l'ai vu, ce que j'ai fait,
ce que j'ai change pour que ca ne recommence pas.

## 2026-12-27 - Coupure brutale de Kafka et du consumer (provoquee)

**Ce que j'ai fait.** En pleine ingestion, `SIGKILL` sur le consumer, puis
`SIGKILL` sur le broker Kafka. Aucun arret propre, aucun vidage de tampon :
les deux processus sont morts avec des messages en memoire.

**Ce que j'ai observe.** Le publisher a echoue a publier son lot, n'a pas
avance sa position dans `outbox_offset`, et a rejoue le meme lot au
redemarrage. Le consumer a repris a son dernier offset valide, donc avant
les messages qu'il avait en tampon au moment du kill.

**Resultat.** 51 752 evenements dans l'outbox, 51 752 lignes en bronze.
Zero perte, zero doublon.

**Pourquoi ca a tenu.** L'ordre des operations, des deux cotes :
on ecrit d'abord, on avance la position ensuite. L'inverse aurait perdu
tout ce qui etait en vol au moment de la coupure.

**Ce que ca ne prouve pas.** Les doublons sont possibles par construction
(au-moins-une-fois) ; ici le hasard a voulu qu'il n'y en ait aucun, parce
que les coupures sont tombees entre deux lots. Le dedoublonnage par
`event_id` reste indispensable en aval, et sera teste en semaine 5.

## 2026-12-27 - Le volume Kafka ne contenait rien

**Comment je l'ai vu.** En voulant rejouer le topic depuis le debut pour
remplir le nouveau stockage objet, le consumer n'a retrouve que 40 884
evenements sur 92 636. Tout ce qui datait d'avant la derniere recreation du
conteneur Kafka avait disparu.

**La cause.** L'image `apache/kafka` ecrit ses journaux dans
`/tmp/kraft-combined-logs` tant qu'on ne lui dit pas le contraire. Mon volume
etait monte sur `/var/lib/kafka/data` : il existait, il etait vide, et il ne
servait a rien. Recreer le conteneur effacait donc le topic entier.

**Le correctif.** `KAFKA_LOG_DIRS: /var/lib/kafka/data` dans le
docker-compose, et volume recree.

**Comment j'ai rattrape.** C'est le moment ou la couche source a montre son
interet : la table `outbox` contenait toujours les 92 636 evenements. J'ai
remis `outbox_offset` a zero, le publisher a tout republie, le consumer a
tout reecrit. Resultat : 92 636 evenements en bronze, zero perte.

**Ce que ca m'apprend.** Un volume monte ne prouve pas que les donnees y
vont. Et un rattrapage ne se teste pas le jour ou on en a besoin : si
l'`outbox` n'avait pas ete conservee, cette erreur de configuration aurait
coute l'historique complet.

## 2026-12-27 - Deux tests rouges au premier `dbt build`

**Ce que les tests ont dit.** 8 commandes dont le montant ne correspondait
pas a la somme de leurs lignes, et 2 lignes rattachees a une commande
absente de l'entrepot.

**Mon premier reflexe, et pourquoi il etait mauvais.** Chercher l'erreur
dans les modeles. Il n'y en avait pas.

**La vraie cause.** Toutes les lignes fautives dataient des dernieres
secondes chargees. La boutique ecrit une commande, puis ses lignes, puis son
montant total ; le CDC capte chaque ecriture separement. Couper le flux a un
instant arbitraire revient a regarder une transaction a moitie faite.

**Le correctif.** Une fenetre de stabilite dans `stg_events` : on ne
transforme que les evenements plus vieux que deux minutes.

**Ce que ca m'apprend.** Un test rouge ne designe pas toujours un bug de
code. Ici il a mis le doigt sur une propriete du systeme - le CDC ne livre
pas des transactions, il livre des ecritures - qu'aucune relecture de SQL
n'aurait revelee. Sans ces deux tests, des chiffres faux seraient partis en
production sans que rien ne proteste.

---

## 29 decembre - 11 338 evenements perdus en silence, trouves par hasard

### Ce qui s'est passe

Au redemarrage de la pile apres deux jours d'arret, `dbt build` a signale
quatre tests rouges. Deux etaient connus (le bord du flux, voir plus haut).
Les deux autres etaient nouveaux : 127 commandes rattachees a aucune
version de client.

Un client ne peut pas commander avant d'exister. Les evenements de creation
de ces clients n'etaient donc jamais arrives.

Verification sur la suite des `event_id`, qui est continue par construction :

```
 debut_trou  fin_trou   manquants
     118641    129974       11334
```

Un trou de 11 334 evenements, au milieu, datant du 27 decembre.

### La cause

Trois faits qui, pris separement, sont anodins.

1. La couche bronze tourne en local sur LocalStack, edition communautaire,
   qui garde son etat **en memoire**. Un `docker compose down` l'efface.
2. Le consumer valide sa position dans Kafka une fois les fichiers ecrits.
   Pour lui, ces evenements etaient livres.
3. Le DAG n'avait pas encore charge les derniers fichiers quand la pile a
   ete arretee.

Resultat : les evenements etaient sortis de Kafka, jamais entres dans
l'entrepot, et leur seule copie intermediaire a disparu a l'arret. Personne
n'allait les relire.

### Ce que ca dit vraiment

La lecon facile serait "LocalStack ne persiste pas". Ce n'est pas la bonne.

La bonne est qu'**un etage intermediaire peut toujours etre perdu** -
emulateur efface, bucket mal configure, retention trop courte, region
supprimee. Une chaine qui ne sait pas se reconstruire depuis sa source de
verite n'est pas robuste, elle a seulement eu de la chance.

Ici la source de verite existait : la table `outbox` de la boutique
contenait les 11 338 evenements, intacts. Ce qui manquait, c'etait le
moyen de les y reprendre.

Note sur `verify.py` (semaine 2) : il compare l'outbox a bronze. Tant que
bronze etait durable, c'etait une mesure de completude valable. Elle ne
l'est plus - bronze n'est qu'une fenetre. La mesure de reference est
desormais `quality/sla.py`, qui compare l'outbox a l'entrepot.

### Ce qui l'a trouve

Pas les 37 tests dbt : sur les donnees presentes, tout etait coherent.
Un test d'unicite passe tres bien sur des donnees amputees.

Ce sont les deux tests de relation - des commandes sans client - puis la
mesure de completude de bout en bout qui ont donne le chiffre exact. C'est
l'argument de la semaine 5 en une phrase : **les tests internes verifient
la coherence, seul un controle qui regarde les deux extremites verifie la
completude.**

### La reparation

`quality/reconcile.py`, ecrit pour l'occasion : il compare les `event_id`
de l'outbox a ceux de l'entrepot et republie les manquants dans Kafka. Ils
repassent ensuite par le consumer, bronze et le DAG, exactement comme les
autres.

```
11338 evenements manquants dans l'entrepot
  du plus ancien 118630 au plus recent 129974
  11338/11338 republies
```

Puis, apres rechargement :

```
  evenements boutique  : 216833
  evenements entrepot  : 216833
  completude           : 100.0 %
```

Et `dbt build` : **50 PASS, 0 ERROR**.

### L'incident dans l'incident

La premiere version de `reconcile.py` recopiait le format des messages au
lieu de le partager avec le publisher. Elle a oublie `published_at`.

Le consumer a plante sur le premier message incomplet. Comme il ne valide
sa position qu'apres avoir ecrit, il a relu le meme message, replante, et
recommence - **un seul message defectueux arretait toute la chaine**.

Deux corrections, les deux utiles :

- `reconcile.py` importe `to_message()` depuis `publisher.py`. Le contrat
  de message est defini une fois. Un contrat recopie est un contrat qui
  divergera.
- Le consumer verifie les champs attendus et met de cote ce qu'il ne sait
  pas traiter, en le comptant. Un message qu'on ne sait pas lire ne doit
  pas prendre le flux en otage. C'est l'idee d'une file de rebut, dans sa
  forme la plus simple.

### Ce qui reste a faire

Bronze reste volatile en local. En production sur S3 la question ne se pose
pas, mais le projet doit rester reparable sans y penser : la reconciliation
devrait tourner en tache planifiee, une fois par jour, plutot que d'etre
lancee a la main le jour ou quelqu'un remarque quelque chose.

---

## 29 decembre - panne provoquee : arret du publisher

### Le protocole

`make panne` arrete le publisher. La boutique continue d'ecrire dans son
outbox, Kafka ne recoit plus rien, l'entrepot cesse d'avancer. Rien ne
tombe en erreur : tous les composants restants font leur travail
normalement, sur des donnees qui vieillissent.

C'est la panne la plus interessante a simuler, parce que c'est la plus
difficile a voir.

### Ce que le DAG a montre

Execution de 22:10, pendant la panne :

```
prepare_warehouse  success
list_new_files     success
load               success
report             success
dbt_build          success
controle_sla       failed
```

**Toute la chaine verte, sauf le controle.** C'est exactement le message
de la semaine 5 : un pipeline qui s'execute correctement ne dit rien sur
la qualite de ce qu'il transporte.

L'alerte est partie par `on_failure_callback`, et le journal l'a gardee.

### Ce que la mesure a montre - et le defaut qu'elle a revele

```
22:03  completude=99.444%  fraicheur= 4.5 min  "manquants" 1264
22:06  completude=96.146%  fraicheur= 7.5 min  "manquants" 9061
22:09  completude=93.102%  fraicheur=10.5 min  "manquants" 16749
22:12  completude=90.151%  fraicheur=13.6 min  "manquants" 24697
```

La detection en deux minutes et demie avait l'air excellente. Elle etait
fausse.

Apres le redemarrage du publisher a 22:12, le contrat est remonte a 100 %
a 22:20 - puis redescendu a 98,8 % a 22:23, et 96,2 % a 22:26, alors que
tout fonctionnait. L'indicateur **oscillait au rythme du DAG**.

La cause : il comparait l'outbox entier a l'entrepot. Or le DAG ne charge
que toutes les dix minutes. Entre deux passages, il manque legitimement
jusqu'a dix minutes d'evenements. L'indicateur confondait **perdu** et
**pas encore charge**, et serait passe au rouge trois fois par heure en
fonctionnement normal.

Un indicateur qui crie au loup est pire que pas d'indicateur : au bout de
trois jours, plus personne ne le lit. C'est de cette facon que les vraies
alertes se perdent.

### La correction

Deux questions distinctes, deux mesures distinctes :

| Question | Mesure | Gravite |
|---|---|---|
| L'entrepot a-t-il des **trous** ? | completude, sous le dernier `event_id` connu de l'entrepot | perte : rien ne la comblera |
| L'entrepot est-il **en retard** ? | fraicheur, en minutes | retard : il se rattrape |

En regime normal, le controle affiche desormais :

```
  evenements attendus  : 276434 (sous l'event_id 276434)
  evenements arrives   : 276434
  trous                : 0
  encore en route      : 20546 (normal entre deux passages du DAG)
  completude           : 100.0 %
  fraicheur            : 9.9 min (seuil 30.0 min)
```

Les 20 546 evenements "en route" sont affiches sans declencher quoi que ce
soit : c'est une information, pas une anomalie.

### Ce que detecte quoi, apres correction

L'arret du publisher ne cree aucun trou - rien n'est perdu, tout attend
dans l'outbox. Il est donc detecte par la **fraicheur**, qui montait d'une
minute par minute pendant la panne (4,5 → 13,6 en neuf minutes) et aurait
franchi les 30 minutes promises vers T+27.

Deux paliers, verifies tous les deux :

- **15 minutes** : `dbt source freshness` passe en avertissement
- **30 minutes** : le controle echoue, l'alerte part, le DAG vire au rouge

```
$ SLA_FRAICHEUR_MINUTES=5 python sla.py
ROMPU : fraicheur 10.4 min > 5.0 min promises
code de sortie = 1
```

(seuil abaisse a 5 minutes pour la demonstration, afin de ne pas attendre
une demi-heure ; le seuil reel reste 30.)

### Temps de retablissement

Publisher redemarre a 22:12:26, entrepot a jour a 22:20:11 : **7 min 45**,
sans intervention. Le delai est celui du prochain passage du DAG, plus le
rattrapage du retard accumule par le publisher.

Aucune perte : la position de publication avait ete conservee, l'outbox
avait tout garde. C'est le tampon qui joue son role, exactement comme en
semaine 2.

---

## 29 decembre - la marge de temps ne suffisait pas

### Le symptome

Apres la panne provoquee, `dbt build` a de nouveau signale une commande
dont le montant ne correspondait pas a ses lignes :

```
 order_id  total_amount  items_total     ecart
    29376           0.0     62727.43  62727.43
```

Le meme symptome qu'en semaine 4, que la marge de 120 secondes etait
censee avoir regle.

### La cause

La transaction complete, lue dans l'outbox :

```
 event_id | table       | op | pk    | changed_at
   271323 | orders      | c  | 29376 | 22:18:00.908307
   271324 | order_items | c  | 73376 | 22:18:00.912597
   271326 | order_items | c  | 73377 | 22:18:00.920490
   271328 | order_items | c  | 73378 | 22:18:00.928325
   271330 | order_items | c  | 73379 | 22:18:00.935020
   271332 | orders      | u  | 29376 | 22:18:00.941170   <- le montant
```

Trente-trois millisecondes du debut a la fin. La coupure etait a
**22:18:00.922864** : au milieu.

La marge de temps n'avait pas echoue par manque de marge. Elle avait
echoue parce qu'**une coupure temporelle est toujours arbitraire** : ou
qu'on la place, elle peut tomber a l'interieur d'une transaction. Deux
minutes rendent l'evenement rare - sur ce volume, une fois par heure
environ - mais rare n'est pas jamais, et un chiffre faux publie une fois
par heure est un chiffre faux.

### La correction

Chaque evenement porte desormais l'identifiant de sa transaction, pose par
PostgreSQL au moment de l'ecriture :

```sql
tx_id BIGINT NOT NULL DEFAULT txid_current()
```

Il voyage jusqu'a l'entrepot, et `stg_events` s'arrete avant la derniere
transaction connue - la seule dont on ne peut pas affirmer qu'elle est
complete :

```sql
and (tx_id is null or tx_id < bounds.tx_ouverte)
```

La coupure n'est plus une horloge, c'est une frontiere de transaction.
Le resultat n'est plus probable, il est exact.

La marge de temps est conservee : elle ne sert plus a la coherence, mais
elle lisse le bord du flux et ne coute que deux minutes sur les trente
promises.

Trois `dbt build` consecutifs, sur un flux en mouvement :

```
essai 1 : PASS=50 ERROR=0
essai 2 : PASS=50 ERROR=0
essai 3 : PASS=50 ERROR=0
```

### L'effet de bord : evolution de schema

Ajouter une colonne a casse le chargement. La couche bronze est immuable :
les fichiers ecrits avant l'ajout ne contiennent pas `tx_id`, et ne le
contiendront jamais. Le chargeur, qui exigeait toutes les colonnes, a
refuse de les relire.

C'est le defaut qui rend un historique inutilisable : on le garde pour
pouvoir rejouer, et on ne peut plus le rejouer. Le chargeur construit
desormais sa projection a partir de ce que chaque fichier contient
reellement, en comblant les colonnes absentes par NULL.

### Ce que ca vaut en entretien

"J'ai mis une marge de deux minutes" est une rustine. "Le CDC capte des
ecritures, pas des transactions ; une coupure temporelle est toujours
arbitraire, donc je coupe sur une frontiere de transaction" est une
comprehension du probleme.

C'est aussi, exactement, ce que fait Debezium avec ses metadonnees de
transaction - ce qui donnera son sens a la migration prevue.
