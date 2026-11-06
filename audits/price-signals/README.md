# Essai local de l'index historique de variations

Essai du 6 novembre 2026. **Faisable avec une mémoire bornée ; recherches
combinées encore trop lentes pour une interface interactive.** Aucune activation
en production. Tous les calculs s'exécutent sur la machine locale. Le VPS a
uniquement fourni une copie en lecture seule de fichiers et de métadonnées.

## Résultats

Machine locale : Ryzen 5 3600, 6 cœurs / 12 threads, environ 15,5 Gio de RAM,
stockage local NVMe. Compilation Rust release. Un thread de calcul, priorité
réduite, cache disque non purgé. Les mesures et compteurs sont dans
[summary.json](summary.json).

| Mesure | Résultat |
| --- | ---: |
| Événements fournisseur des deux jours | 35 880 275 |
| Événements avec l'heure de contexte | 36 774 145 |
| Opérations SOL normalisées, avant minimum | 34 213 480 |
| Opérations conservées après minimum, avec contexte | 26 627 323 |
| Séries mint/pool/protocole/décimales rencontrées | 93 599 |
| Séries avec au moins une opération retenue dans les deux jours | 81 651 |
| Minima enregistrés | 275 694 |
| Index final, métadonnées et index de recherche inclus | **45 129 728 octets, soit 45,1 Mo / 43,0 Mio** |
| Lecture et normalisation des sources, mesure unique | **784 s, soit environ 13 min** |
| Construction de l'index après normalisation, mesure unique | **26 s** |
| Pic RSS pendant lecture et normalisation | **240,3 Mio** |
| Pic RSS pendant construction de l'index | **97,3 Mio** |
| Pic RSS des cinq recherches complètes | **159,8 Mio** |
| Fichiers temporaires binaires | **1 915 954 880 octets, supprimés après construction** |

Le temps interne de construction est de 25,48 s. Les mesures externes de
lecture et de construction utilisaient un contrôle de fin toutes les secondes,
avec au plus une seconde de surestimation. Le wrapper a ensuite été corrigé
pour relever directement la fin du processus lors des cinq recherches finales.

Les deux jours produisent 102 098 couples série/jour, dont certains n'ont plus
d'opération après filtrage. L'index contient environ 18,5 Mo de minima, 16,5 Mo
de définitions de séries, 4,6 Mo d'index de recherche, 3,9 Mo de références de
blocs et 1,5 Mo de couverture. Détail : [storage-breakdown.json](storage-breakdown.json).
Il ne stocke pas toutes les courbes ni une entrée pour chaque trade.

### Recherche complète mesurée

Requête : une hausse d'au moins +1000 % et une chute d'au moins un facteur 11,
soit environ -90,91 %, dans la même fenêtre de 15 s, quelque part dans les
deux journées. Les jambes peuvent partager un point et leur ordre est libre.

- **826 séries candidates ; 150 séries correspondantes après relecture exacte.**
- **Médiane 39,73 s**, intervalle **38,73–39,91 s**, sur cinq exécutions.
- Résultats identiques sur les cinq passages ; aucune erreur d'exécution.
- Chaque passage décode 2 715 blocs, soit 119 822 593 octets compressés et
  2 525 564 lignes fournisseur, pour retrouver 1 944 921 opérations de ces séries.
- Médiane du préfiltre SQL : **2,78 ms**. Chargement du catalogue : **76 ms**.
- Chargement, normalisation et tri des opérations candidates : **39,60 s**.
  Calcul exact des mouvements : **58 ms**. Les médianes de phases ne s'additionnent
  pas nécessairement à la médiane du temps total.

Le processus consomme environ un cœur : médiane 39,58 s de CPU pour environ
39,75 s de temps mur externe. Après le premier passage, les compteurs système
n'indiquent plus de lecture physique disque pour ces requêtes, mais le programme
relit et décode toujours 119,8 Mo de blocs depuis le cache. Les chronométrages de
phases localisent le coût dans la préparation des opérations sources, pas dans
les deux files de calcul. Ce n'est donc pas un résultat de recherche en quelques
millisecondes. Le détail des cinq passages est dans `query-1.json` à `query-5.json`,
avec leurs mesures système `resources-query-*.json`.

La sélection SQL seule a aussi été répétée cinq fois pour 30 configurations
de seuil/durée/mode. Par exemple +100 % en 15 s sélectionne 23 486 séries,
contre 1 408 pour +1000 % en 15 s. Ces nombres sont des **candidats**, pas des
résultats exacts. Les recherches complètes plus larges n'ont pas été chronométrées.
Voir [prefilter.json](prefilter.json).

### Exactitude et couverture

L'oracle exhaustif confirme 737 séries ou préfixes, soit 6 313 351 paires
examinées. La relecture THP2 confirme 1 003 témoins, dont 11 traversant minuit,
sans échec. Aucun retour en arrière de timestamp n'a été détecté dans les
séries traitées. Les tests synthétiques vérifient aussi ce cas et le filtre.

Le test exclut 2 914 467 opérations dans d'autres devises, 2 379 opérations de
montant/décimales non admissibles et compte **5 203 opérations non normalisées**.
Le minimum de 0,001 SOL retire 7 586 157 opérations supplémentaires. Ces exclusions
ne sont pas des erreurs de calcul, mais elles limitent la couverture. Les 150
correspondances sont des résultats sur les données retenues, pas une certification
exhaustive du marché ni des mouvements exploitables en trading. Le taux de
signaux économiquement trompeurs n'a pas été évalué.

### Recalcul indépendant par Opus 5.5 low

Une seconde revue a porté sur les calculs du prototype et le résultat, sans
évaluer les mesures de ressources. Opus a relu les 48 fichiers horaires et
recalculé la requête ×11 / ÷11 dans 15 s sur toutes les séries admises, sans
utiliser les files monotones, le préfiltre ou les références de blocs de l'index.
Son prédicat de seuil utilise des produits croisés avec dépassement contrôlé,
indépendamment de la fonction `qualifies` du prototype.

Le recalcul donne **exactement les mêmes 150 séries**. La comparaison des listes
archivées confirme 150 correspondances, aucune série supplémentaire et aucune
manquante. Cinq témoins ont également été vérifiés avec des fractions exactes.
Le compte rendu est conservé dans [opus-review.md](opus-review.md), la comparaison
dans [opus-comparison.json](opus-comparison.json), et le programme et ses sorties
dans [opus-verification/](opus-verification/).

Cette vérification complète concerne cette requête et les fichiers locaux
examinés. Elle partage le normaliseur `ops::row_ops` et l'ordre fournisseur avec
le prototype. Les autres paramètres n'ont pas fait l'objet d'un recalcul complet.

La revue relève aussi **32 opérations dont l'heure de rangement diffère de
l'heure du timestamp**. Les deux calculs peuvent manquer une opération datée du
2 novembre si elle est rangée dans l'heure du 3 novembre à 00 h, absente de la
copie locale. Le chiffre de 150 est donc exact pour les opérations retenues des
fichiers examinés ; l'exhaustivité de toute la fenêtre de timestamps reste à
établir. Une généralisation doit définir et vérifier le traitement des fichiers
voisins et des retards fournisseur avant d'annoncer cette garantie.

### Décision après ce test

Conserver les calculs partagés et le traitement par morceaux : ils fonctionnent
avec quelques centaines de Mio. Conserver aussi l'idée d'un index disque ; son
coût sur ces deux journées est faible par rapport aux blocs sources.

Avant une recherche interactive sur trois mois, réduire les relectures des
combinaisons : le résumé journalier peut trouver une hausse et une chute trop
éloignées, puis oblige à décoder de nombreux blocs pour le vérifier. Un index
temporel plus précis ou un accès direct aux seuls points nécessaires doit être
testé. Cette suite n'est pas encore implémentée ni mesurée.

Une multiplication purement linéaire de 45,1 Mo par 45 donne environ **2,03 Go
pour 90 jours**. C'est un ordre de grandeur conditionnel, pas un résultat : nombre
de nouveaux tokens, activité et réutilisation du catalogue peuvent changer.
La mémoire ne doit pas être multipliée par 45 ; la construction doit avancer
par journées. Le prototype garde un catalogue de séries pour son lot de deux
jours et ne prétend pas que son exécution inchangée sur 90 jours restera sous
le plafond. Le catalogue global devra être consulté sur disque.

## Question mesurée

Déterminer le coût réel d'un index de variations sur deux jours complets :
mémoire maximale des processus, temps de construction, espace temporaire,
taille de l'index et lectures nécessaires à une recherche exacte. Le critère
de faisabilité mémoire est un processus sous un plafond d'espace d'adressage
de 768 Mio, sans charger les deux jours en mémoire. Ce plafond n'est pas une
mesure de RAM consommée ; le pic RSS est mesuré séparément. Le cache de fichiers
du système reste hors de ce plafond et peut utiliser de la mémoire récupérable.

Le test ne compare pas deux implémentations pour annoncer un gain de vitesse.
La construction complète est une mesure exploratoire unique. La sélection
des candidats est répétée cinq fois ; les recherches complètes sont mesurées
séparément et leur nombre d'exécutions doit accompagner les résultats.

## Entrée et périmètre

- 1er et 2 novembre 2026 UTC, avec le 31 octobre à 23 h comme contexte.
- 49 heures, 36 774 145 lignes fournisseur, 35 165 blocs.
- 1 849 443 384 octets de blocs compressés ; signatures déjà absentes.
- Copie locale des blocs, du dictionnaire d'adresses et d'un index source réduit
  aux tables `hours` et `blocks` des heures choisies. L'historique distant reste
  inchangé. Les tailles des 49 fichiers correspondent à leurs métadonnées.
- Opérations Pump.fun et PumpSwap cotées en SOL, quantités strictement positives,
  décimales de cotation 9 et décimales du token au plus 18. Les autres devises,
  montants invalides, pools inconnus et échecs de normalisation sont comptés.
- Prix moyen `quoteAmount/tokenAmount` par opération du breakdown. Ce n'est
  pas le prix marginal du pool ni une cotation d'exécution.
- Le minimum de test est 0,001 SOL par opération. C'est une valeur expérimentale,
  pas un seuil de qualité validé. Le filtre s'applique aux deux extrémités.
- Facteurs entiers 2 à 11, soit hausses de +100 à +1000 %, ou divisions du prix
  par 2 à 11 pour les chutes. Durées maximales jusqu'à une heure.
- Les journées de l'index sont celles de la fin du mouvement. La relecture
  exacte exige que tous les points soient dans les deux jours demandés.

La couverture porte sur les opérations normalisées de ce périmètre. Un échec
de normalisation ne prouve pas l'absence d'un mouvement dans les données
écartées. Les retours en arrière des timestamps séparent les époques de calcul
et sont comptés. Ce prototype ne certifie pas la couverture de la chaîne.

## Organisation du prototype

`examples/price_signal_audit.rs` est un exécutable expérimental isolé. Il ne
modifie pas le service Rust, la gateway ou le format THP2.

1. `extract` lit chaque bloc source une fois. Les opérations utiles sont écrites
   dans 256 fichiers temporaires de petits enregistrements binaires. Le cumul
   temporaire est limité à 6 Gio et le nombre de séries à 500 000.
2. `index` lit un fichier à la fois, le trie par série et ordre fournisseur,
   puis calcule les deux files monotones. Une partition est limitée à 128 Mio.
   Un dépassement fait échouer la tâche explicitement, sans résultat complet.
3. L'index SQLite neuf est construit dans une seule transaction. Il conserve
   jusqu'à vingt minima par série et jour, les positions
   sources des témoins, les références de blocs et la couverture. L'index de
   recherche fait partie de la taille mesurée. Aucune dépendance aux fichiers
   temporaires n'est nécessaire pour interroger l'index final.
4. `query` sélectionne les séries candidates dans l'index puis relit les blocs
   THP2 concernés. En mode `both`, les deux jambes doivent tenir dans la même
   fenêtre, égale à la durée demandée. Les jambes peuvent partager un point.
   La sélection journalière est seulement un filtre conservateur.

Les comparaisons de prix sont entières. Deux produits de quantités i64 tiennent
dans u128 ; pour les facteurs entiers de cette expérience, une division entière
évite la multiplication supplémentaire qui pourrait dépasser u128. Le support
des seuils rationnels personnalisés ne fait pas partie de cet essai.

## Vérification

- Tests Rust avec oracle exhaustif sur séquences reproductibles, égalités,
  minuit, durées limites, changements d'époque et grandes quantités.
- Tests du filtre de montant sur pics isolés, plus vérification du mode combiné.
- Pendant la construction, vérification exhaustive de séries sélectionnées
  de façon déterministe ; pour les séries longues, vérification d'un préfixe
  de 512 opérations. Le rapport compte séries/préfixes et paires examinées.
- `verify` relit environ mille témoins directement depuis les blocs THP2 et
  recalcule prix, durée, ordre fournisseur, identité de série et montant minimal.
- Contrôle du nombre de lignes de chaque heure, des révisions locales sources
  et de l'intégrité SQLite. Les sorties portent un marqueur de fin de construction.

## Reproduction locale

Les données et résultats volumineux sont dans `data/price-signals/`, ignoré par
Git. Les rapports sont copiés dans ce répertoire d'audit. Les partitions
temporaires ont été supprimées ; il faut refaire `extract` dans un nouveau
répertoire pour reconstruire l'index. Les sources locales et les index sont
conservés. L'index final mesuré s'appelle `filtered-tuned.sqlite`.

```sh
cargo build --release --locked --offline --example price_signal_audit
cargo test --release --locked --offline --example price_signal_audit
python3 scripts/measure-price-signals.py data/price-signals/extract-measurement.json \
  target/release/examples/price_signal_audit extract \
  data/price-signals/source data/price-signals/work 2026-11-01-00 2026-11-03-00
python3 scripts/measure-price-signals.py data/price-signals/index-measurement.json \
  target/release/examples/price_signal_audit index data/price-signals/work 1000000 filtered
target/release/examples/price_signal_audit verify data/price-signals/work filtered
python3 scripts/bench-price-signal-index.py data/price-signals/work/filtered.sqlite \
  data/price-signals/prefilter.json
target/release/examples/price_signal_audit query data/price-signals/work filtered 11 15000 both
```

Utiliser de nouveaux chemins de sortie pour répéter une construction. Une première
version avait une lecture de catalogue non tamponnée et une transaction par
partition. Ces coûts évitables ont été corrigés avant les cinq recherches finales.
Les deux constructions ont exactement les mêmes lignes dans leurs tables,
vérifiées intégralement : [index-equivalence.json](index-equivalence.json).
Leurs temps ne servent pas à annoncer un gain entre deux algorithmes.

Le wrapper
mesure le temps mur, le CPU utilisateur/système, le pic RSS et les entrées/sorties
du processus. Il enregistre aussi les erreurs et échantillonne RSS/CPU/I/O chaque
seconde. Le programme tourne en priorité réduite sur un seul thread de calcul.
Le cache disque n'est pas purgé ; la copie récente des sources peut le réchauffer.

## Limites à garder dans la conclusion

Deux journées ne représentent pas nécessairement trois mois. Une projection de
taille par série/jour n'est pas une mesure sur trois mois. Le coût fixe des séries
ne croît pas comme les minima journaliers. Les relectures de blocs partagés,
les recherches larges et les motifs combinés peuvent dominer le temps de réponse.
Le test doit présenter ce coût complet, pas seulement le temps SQL du préfiltre.

Le prototype s'arrête au dépassement de ses budgets ; la reprise fine et le
déversement automatique d'une partition trop grande restent à implémenter. Il
ne fournit pas de signaux live ni d'interface utilisateur. La seconde revue Opus
confirme les calculs et la liste des 150 séries dans le périmètre décrit plus
haut ; elle ne valide pas les performances ou l'exploitation sur trois mois.
