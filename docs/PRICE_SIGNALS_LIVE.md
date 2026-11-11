# Signaux de variations en direct

Le canal WebSocket `signals` accepte désormais `metric: "price_variation"`.
Les fonctions hébergées y accèdent par le trigger `priceVariation`.
Le journal Rust transmet les nouvelles opérations à un traitement de prix séparé,
par une file bornée et sans attendre son résultat. Phoenix gère les abonnements
et transmet les notifications.
L'index historique et les trois mois de données ne sont pas chargés dans ce moteur.

## Abonnement

Après avoir rejoint le canal `signals`, envoyer l'événement `subscribe` :

```json
{
  "metric": "price_variation",
  "scope": "global",
  "mode": "both",
  "factor": 11,
  "durationMs": 15000
}
```

Pour un token précis, utiliser `"scope": "token"` et ajouter `"mint": "…"`.
La réponse contient `id`, `state`, `metric`, `quoteMint` et `minimumQuoteRaw`.
La désinscription reste `unsubscribe {"id":"…"}`. Les abonnements de prix
et de volume consomment le même quota de connexion.

- `mode` accepte `rise`, `fall` ou `both`.
- `factor` va de 1,01 à 11 avec quatre décimales au plus (`1.2`, `1.1111`).
  Une hausse de facteur 11 signifie +1000 % ; une chute de facteur 11 signifie
  un prix divisé par 11, environ −90,91 %. Une hausse de 20 % est le facteur
  1,2 ; une baisse de 10 % est 1/0,9 ≈ 1,1111. Le canal WebSocket accepte pour
  l'instant les entiers 2 à 11 ; les décimaux passent par les abonnements
  hébergés (`priceVariation`) et l'API interne des baux. Un facteur entier
  s'écrit et se renvoie en entier (`"factor":3`), un décimal en nombre
  décimal (`"factor":1.25`).
- `durationMs` est une durée maximale entière entre 15 000 et 3 600 000 ms.
  Un départ exactement à cette limite est inclus.
- En mode `both`, les deux mouvements utilisent le même facteur et leurs quatre
  observations doivent tenir dans la même fenêtre. L'ordre est libre et un
  point peut être partagé. Aucun motif ordonné n'est promis.
- Cette première version traite les opérations cotées en SOL, avec au moins
  1 000 000 lamports par opération, soit 0,001 SOL. Le filtre est commun à tous.
  Les paramètres de devise, seuils distincts ou confirmation multiple ne sont
  pas acceptés silencieusement.

Exemple Phoenix brut :

```text
["1","1","signals","phx_join",{}]
["1","2","signals","subscribe",{"metric":"price_variation","scope":"global","mode":"rise","factor":2,"durationMs":30000}]
```

## Notifications et disponibilité

Les résultats arrivent dans l'événement `signal`, avec `metric: "price_variation"`,
`subscription`, `series`, `rule`, `legs`, `observedAtMs` et `emittedAtMs`.
Chaque jambe contient sa direction et les deux points témoins. Les quantités
brutes sont des chaînes décimales exactes ; `operationSeq` donne l'ordre dans
la publication Rust courante. Deux opérations au même timestamp peuvent avoir
une durée nulle, sans garantie d'instantanéité physique.

Le prix est le **prix moyen d'exécution observé**, indiqué par
`priceBasis: "average_execution_price"`. Ce n'est pas un prix marginal du pool.
Le minimum de montant écarte la poussière, mais ne garantit pas qu'un mouvement
soit exploitable ni confirmé par plusieurs transactions.

Une règle avertit une fois à l'entrée dans un épisode satisfaisant sa condition.
Un retour à faux ou l'expiration de la preuve permet une nouvelle alerte.
L'expiration est évaluée avant d'ajouter la nouvelle preuve. L'abonnement ne
rejoue pas un événement antérieur ; le passage en état prêt ne produit pas,
à lui seul, d'alerte.

Les événements `status` du prix portent `metric: "price_variation"` :

- `warming_up` : la fenêtre de couverture n'est pas encore complète.
- `ready` : la règle dispose de sa couverture globale. `warmingMints` indique
  combien de tokens restent temporairement exclus après une erreur ciblée.
- `capacity_limited` : le budget du moteur a été dépassé ; il attend avant
  de reconstruire une couverture complète.
- `gap` : une reprise a abandonné un intervalle de notifications. Le statut
  indique les curseurs `previousAfterSeq` et `resumeAfterSeq`, ainsi que les
  instances concernées. Il précède `upstream: "available"`. Un redémarrage du
  gestionnaire Phoenix signale aussi un trou, mais sans curseurs conservés.
- `upstream: "unavailable"` ou `state: "unavailable"` : la livraison ou le
  renouvellement de l'abonnement est interrompu. Aucun replay n'est promis.

Une erreur de source attribuable à un mint réinitialise ses séries seulement.
Le client reçoit alors un statut `scope: "token"` avec ce `mint`, sa nouvelle
`coverageSinceMs` et `state: "warming_up"`. Un abonnement global peut continuer
à recevoir des signaux sur les autres tokens. Les preuves encore en tampon du
mint invalidé sont révoquées, sans rompre la séquence des autres notifications.
Une erreur non attribuable, une réécriture, une déconnexion ou un redémarrage
réinitialise la couverture globale. Les cumuls de volume conservent leur
politique d'invalidation existante.

Après un reset, il faut une fenêtre complète de nouvelles données avant
l'éligibilité du périmètre touché. Les opérations anciennes au démarrage ne sont
pas rejouées. Les trades trop anciens ou futurs sont refusés. La fraîcheur est
contrôlée sur la réception et le timestamp de l'opération ; une fenêtre de 15 s
ne garantit pas une notification livrée en moins de 15 s.

## Organisation et budgets

Deux files de points utiles sont partagées par série, séparée par mint, pool,
protocole et décimales. Le fallback Pump.fun sans `poolId` utilise son mint,
car il identifie sa courbe unique. PumpSwap sans identité de pool est refusé.
Les règles identiques sont partagées entre baux. Pour chaque trade, le moteur
ne visite que les règles globales et les règles du token (index par mint), et
fait une recherche binaire par couple (direction, facteur) distinct parmi
elles, pas par règle ni par bail ; chaque durée réutilise le départ admissible
le plus récent. Le facteur est stocké en dix-millièmes ; la comparaison
`fin × 10 000 ≥ départ × facteur` est faite en entier exact sur 256 bits.

Un épisode (série, règle) n'est gardé que s'il porte quelque chose : preuve en
cours ou état actif. En `rise` et `fall`, il tient en 16 octets (début de la
preuve et état) ; seul `both` garde ses deux preuves. Les épisodes inactifs
disparaissent au trade suivant ou à l'entretien.

Les calculs regardent au plus une heure de temps fournisseur. L'entretien sans
nouveau trade conserve aussi la marge de retard autorisée, 30 s par défaut,
pour ne pas expirer une preuve avant l'arrivée d'une opération encore admissible.
Les séries inactives et les règles sans abonnement disparaissent.

Les limites initiales sont explicites et arrêtent la détection en cas de saturation :

| État | Limite |
| --- | ---: |
| Règles globales distinctes | 128 |
| Règles distinctes sur un token (tous tokens confondus) | 4 096 |
| Abonnements internes renouvelables | 16 384 |
| Séries suivies et exceptions de couverture par mint | 20 000 chacune |
| Emplacements alloués aux deux files d'une série | 16 384 |
| États d'épisode série/règle non vides | 1 000 000 |
| Estimation des allocations des séries | 128 Mio |
| Tampon de notifications | 10 000 entrées et 8 Mio sérialisés |
| File d'entrée du traitement de prix | 4 096 commandes |

La limite en octets est une estimation des structures, pas un plafond de RSS.
Mesure (rejeu d'une heure réelle, 925 000 trades SOL, 4 660 tokens, 2026-11,
`tests/price_signals_bench.rs`, release, un cœur) : 1 000 baux mêlant facteurs
décimaux et entiers, trois modes et six durées (974 règles, dont 100 globales)
coûtent 34 µs par trade (22 recherches par trade) pour 21 000 épisodes et
17 Mio estimés ; 10 000 baux (4 224 règles, plafonds atteints) 50 µs par trade,
31 000 épisodes, 21 Mio. Le pire cas global (128 règles globales distinctes,
facteurs dès 1,01) coûte 39 µs par trade, 33 000 épisodes, 20 Mio. À 257 trades/s,
c'est environ 1 % d'un cœur. Le renouvellement de 10 000 baux prend 30 ms par
tour de 20 s.

Les tables de règles, exceptions de couverture, allocations JSON et requêtes
HTTP ont un coût supplémentaire borné par leurs quotas. Au dépassement d'un
budget de calcul, cette version remet le moteur en attente pendant 60 s,
puis recommence sa couverture. Elle ne supprime pas discrètement des points
nécessaires en continuant à annoncer des résultats complets.

Le traitement Rust possède seul l'état des prix. La publication des volumes
n'attend jamais ses calculs, ses statuts ou ses réponses HTTP. Les appels HTTP
libèrent le verrou du flux avant d'attendre le prix, avec une limite de 1,5 s.
Une file pleine provoque `price_queue_overflow` : la couverture et les alertes
encore en tampon sont invalidées, les commandes antérieures sont abandonnées,
et une nouvelle fenêtre complète est nécessaire. Les états sont entretenus
même sans nouvelles opérations.

Les exceptions de couverture sont indexées par date. Compter les mints en
préparation utilise une recherche binaire pour une règle globale et une lecture
directe pour un token ; chaque interrogation ne rescane plus tous les mints
pour chacune des règles. La mise à jour de l'index trié reste linéaire au nombre
d'exceptions lors d'une invalidation, hors du verrou de publication.

Un gestionnaire Phoenix possède les abonnements et surveille les canaux clients.
Il renouvelle toutes les 20 s les baux qui expirent après 60 s, par lots de
256, avec huit requêtes simultanées au maximum et une échéance globale de 5 s.
Les canaux ne font aucun appel réseau pour renouveler ou libérer ces baux.
La fermeture d'un canal lance le nettoyage en arrière-plan ; l'expiration du
bail couvre l'échec de sa libération.

Ce même gestionnaire fixe les curseurs de reprise et distribue les événements.
Il suspend les lectures pendant une tournée de renouvellement. Une reprise
établit le nouveau curseur de chaque abonnement, annonce explicitement le trou,
puis la disponibilité. Les événements postérieurs à ce curseur restent à lire.
Un renouvellement normal conserve le curseur existant. Des abonnements identiques
partagent les calculs, mais reçoivent chacun leur propre notification.

## Contrat interne

Ces routes exigent le même jeton interne que l'API existante :

- `PUT /internal/v1/price-signals/leases/:id` avec la règle sans `metric`.
  Renouvellement idempotent ; changer une règle sous un bail vivant retourne 409.
- `DELETE /internal/v1/price-signals/leases/:id` libère le bail.
- `POST /internal/v1/price-signals/leases/batch` prend
  `{"leases":[{"id":"…","rule":{…}}]}` et retourne
  `{"results":[{"id":"…","status":200,"body":{…}}]}`. Chaque résultat porte
  la réponse du renouvellement ou son erreur. Au plus 256 entrées par lot.
- `POST /internal/v1/price-signals/leases/release` prend `{"ids":["…"]}`,
  au plus 256 identifiants. Les corps des mutations sont limités à 128 Kio.
- `GET /internal/v1/price-signals/events?after_seq=N&limit=1000[&rule_ids=1,2]` fournit le flux
  séquencé, son `instance`, ses statuts de règles et ses compteurs.
  `rule_ids` (64 identifiants au plus) limite `rules` à ces règles : funrun ne
  demande que la sienne, pour que la page ne grossisse pas avec le nombre de
  règles de tous les utilisateurs. Sans ce paramètre, toutes les règles sont
  rapportées (passerelle).

Le flux contient des entrées `type: "signal"` et `type: "coverage_gap"`.
Une notification marquée `invalidated: true` fait avancer le curseur mais ne doit
pas être envoyée au client. Les pertes du tampon ou changements d'instance imposent
une reprise signalée par une indisponibilité puis un statut `gap`. Le poller de prix est
séparé du flux des opérations de volume. Les mutations ne sont pas accessibles
par le contrat des fonctions hébergées en lecture seule : le code client ne
peut pas les appeler. Le superviseur du runtime des fonctions détient seul les
baux de leurs abonnements `priceVariation`, avec des identifiants `fn_…`
distincts de ceux de Phoenix (voir [FUNCTIONS.md](FUNCTIONS.md#signaux-de-prix)).

Le moteur est organisé dans `src/serve/price_signals/` : `model` pour les
calculs et épisodes, `registry` pour les règles et baux, `coverage` pour les
invalidations, `wire` pour les messages et leur tampon, `service` pour la file
et le traitement indépendant. `price_signals.rs` coordonne ces composants.

Branchement dans `journal.rs`,
routes dans `http.rs`, `Gateway.PricePoller`, `Gateway.PriceSignals` et le canal
`GatewayWeb.SignalsChannel`. Validation et limites du rejeu local dans
[le compte rendu](../audits/price-signals-live/README.md).
