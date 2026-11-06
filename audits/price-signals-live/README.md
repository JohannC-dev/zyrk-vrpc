# Intégration locale des variations live

Le moteur de variations est branché sur les opérations normalisées du journal
Rust. Le canal Phoenix `signals` accepte les abonnements de prix. Aucun
chargement des trois mois, aucune modification des sources historiques et
aucun déploiement sur le VPS n'ont été effectués.

Le [contrat utilisateur](../../docs/PRICE_SIGNALS_LIVE.md) donne les paramètres,
un exemple d'abonnement et les états de disponibilité.

## Validation

- 26 tests de bibliothèque Rust passent, dont 13 pour le prix, la couverture
  et son traitement séparé.
- 3 tests d'intégration du prix passent : publication normalisée jusqu'à l'API,
  transport HTTP local avec authentification et refus des mutations depuis les
  fonctions hébergées, renouvellement et libération par lots bornés.
- 10 tests de recherche et 6 tests du service live existant passent.
- Toute la suite Phoenix passe : 65 tests, dont 12 sur les signaux de prix.
  Les cas couvrent notamment un renouvellement bloqué pendant la livraison de
  volume, la désinscription immédiate, la reprise avec une alerte créée pendant
  le renouvellement, les échéances, les lots concurrents et les redémarrages.

Les tests Rust bloquent volontairement le traitement de prix et vérifient que
le journal peut toujours publier une opération de volume. Un autre remplit sa
file et vérifie l'invalidation explicite `price_queue_overflow`. L'index de
couverture est comparé à un comptage exhaustif avec 20 000 mints, après
remplacement et expiration de dates, pour 128 durées.

Ces vérifications ont été exécutées localement après les corrections de revue.
Le détail est conservé dans [review-fixes.json](review-fixes.json).

L'oracle synthétique recalcule toutes les paires sur 150 observations pour
chaque facteur 2 à 11 et chaque mode. Il compare les débuts d'épisodes, pas
seulement l'existence d'un mouvement. D'autres cas couvrent la borne inclusive
à une heure, les grandes quantités, les points partagés, la poussière,
les séries distinctes, la préparation, les données en retard, les retours
arrière de temps, les expirations et la saturation.

## Corrections de revue

Le gestionnaire Phoenix possède les baux et le curseur de livraison. Les canaux
n'attendent plus les appels réseau de renouvellement ou de libération. Les lots
comportent au plus 256 baux, avec huit appels simultanés et une échéance totale
de 5 s. Les lectures sont suspendues pendant un renouvellement. Une reprise
annonce l'intervalle abandonné avant la disponibilité ; un renouvellement normal
conserve le curseur.

Le traitement Rust possède seul l'état des prix. La publication lui transmet
ses observations sans attente dans une file de 4 096 commandes. Les requêtes
HTTP attendent hors du verrou des volumes. Une saturation invalide la couverture
et abandonne les commandes antérieures, avec un trou visible à la lecture.
Le comptage des mints en préparation ne parcourt plus toutes les exceptions
pour chaque règle. Le modèle des épisodes, la couverture, les baux, les messages
et le traitement concurrent sont séparés ; les comptes d'allocations sont
regroupés dans le stockage des séries.

Le rejeu fonctionnel après correction retrouve les mêmes compteurs sur les deux
heures, dont 28 492 notifications et zéro trou relevé. La comparaison porte sur
les compteurs, pas sur chaque preuve événement par événement. Elle utilise le
même moteur et ne constitue pas un nouvel oracle indépendant. Résultat :
[replay-after-review.json](replay-after-review.json).
Ce contrôle ne mesure ni la file asynchrone ni la latence du réseau live.

## Rejeu local initial

Source : fichiers locaux des deux premières heures du 1er novembre 2026 UTC.
Le programme relit chaque heure puis remet ses opérations dans l'ordre
fournisseur. Il simule leur réception et les renouvellements d'abonnement.
Il utilise directement le moteur `Engine` intégré au service, avec 18 règles
mondiales : facteurs 2, 4 et 11 ; hausse, chute et les deux ; 15 s et 1 h.

- 1 578 312 lignes fournisseur, 1 585 177 opérations normalisées.
- 1 096 166 opérations admises par le moteur selon sa politique SOL/montants.
- 28 492 notifications relevées par le consommateur simulé, dont 19 175 pour
  15 s et 9 317 pour 1 h. Ce sont des notifications par règle et par épisode,
  pas un nombre de tokens distincts ou d'occasions de trading.
- Aucun trou de séquence relevé par ce consommateur. Les notifications révoquées
  après erreur ciblée ne sont pas comptées comme livrées.
- 208 opérations non normalisées dans la source. Les compteurs relèvent
  180 invalidations de couverture et les relevés de raison indiquent `source_gap`.
- Au pic des relevés, 4 128 séries et environ 28,6 Mo estimés pour leurs
  files et états. Ce nombre exclut notamment les notifications JSON, les baux,
  les exceptions de couverture et le lecteur de fichiers.
- Le processus complet atteint 298 524 672 octets de RSS, soit 298,5 Mo.
  Cela inclut la normalisation, la remise en ordre d'une heure de données,
  le tampon JSON et le moteur. Ce n'est pas une mesure isolée de la RAM live.

Ce rejeu initial, avant les corrections de revue, a été mesuré **une fois**, pendant d'autres tests locaux. Il prend
80,55 s, sous un plafond d'espace d'adressage de 768 Mio. Il s'agit d'un contrôle
fonctionnel et de ressources sur un lot local. Ce n'est ni un benchmark de
latence réseau, ni une garantie sous charge de production, ni un oracle
indépendant exhaustif pour toutes ces notifications.

Mesures et compteurs exacts : [summary.json](summary.json),
[ressources](replay-final-resources.json),
[sortie du rejeu](replay-final-resources.stdout.log).

## Corrections établies pendant l'essai

Les blocs THP2 physiques ne sont pas chronologiques. Le premier diagnostic
les parcourait directement et simulait donc de faux retards. Il n'est pas
utilisé pour évaluer le moteur final.

L'invalidation globale sur toute erreur de normalisation empêchait les longues
fenêtres d'obtenir une couverture continue. La version retenue invalide toutes
les séries du mint lorsqu'il est identifié avec certitude ; sinon elle invalide
globalement. Les incidents globaux de collecte restent globaux.

Une invalidation ciblée marque les notifications du mint encore en tampon
comme révoquées et publie un événement de couverture dans la même séquence.
Elle préserve les calculs et la livraison des autres tokens. Le poller fait
avancer son curseur sur ces entrées sans diffuser les preuves révoquées.

Les essais intermédiaires sont conservés sous `diagnostics/`. Ils utilisent
une autre organisation du rejeu ou des versions antérieures de l'invalidation.
Leurs durées et nombres de résultats ne sont pas des comparaisons de performance
avec la version retenue.

## Limites avant utilisation en production

Le moteur expose ses limites et les périodes de couverture incomplète.
Le plafond des états est une estimation, pas une limite exacte de RSS.
Une saturation met actuellement tout le moteur en pause, même si une seule
série dépasse sa limite. Les budgets restent à calibrer sur plus de trafic
et avec un nombre représentatif de clients.

Le minimum de 0,001 SOL et les points partagés restent ceux du prototype.
Une impression aberrante au-dessus du minimum peut encore produire un signal.
Les résultats indiquent un prix moyen observé, pas une tendance confirmée.

La latence réelle collecteur → Rust → Phoenix → client reste à mesurer.
Les tests couvrent les frontières HTTP et Phoenix, et le rejeu simule la
réception historique ; ils ne mesurent pas cette chaîne sur le réseau live.
L'intégration locale n'a pas fait l'objet d'une nouvelle revue Opus.

## Reproduction

```sh
cargo test --locked --offline --lib --test price_signals --test serve --test serve_runtime
cargo build --release --locked --offline --example price_signal_live_replay
python3 scripts/measure-price-signals.py /tmp/price-live-new.json target/release/examples/price_signal_live_replay data/price-signals-temporal/source 2026-11-01-00 2
```

La sortie de mesure doit être un nouveau chemin. Les tests HTTP doivent pouvoir
ouvrir un port local. Phoenix a été testé par `mix test` dans l'image locale
`hexpm/elixir:1.17.3-erlang-27.1.2-alpine-3.20.3`, réseau désactivé, avec les
sources du checkout et les dépendances déjà disponibles. Le dashboard est monté
en lecture seule pour le test existant qui vérifie son contrat Convex.
