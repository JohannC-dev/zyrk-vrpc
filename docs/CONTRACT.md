# Contrat interne Rust → Phoenix (`/internal/v1`)

Le contrat courant est **3**, annoncé par `X-Contract-Version: 3`. Les chemins
restent `/internal/v1`. `GET /internal/v1/contract` renvoie
`{contract: 3, compatible: [2, 3], storage: "THP2", order: "provider_hour_line_operation"}`.
La gateway accepte 2 et 3. Le contrat 3 ajoute les heures ouvertes aux cumuls
(`scope: retained_sealed_and_open_hours`, `known` vrai dès une ligne ouverte) et
`coverage.untilMs` ; il reste compatible avec les lecteurs du contrat 2. Le contrat 1, qui promettait des preuves RPC et
un ordre canonique, n'est plus servi. Mettre Rust et Phoenix à jour pendant la
même coupure ; une version incompatible reçoit `502 upstream_contract_mismatch`.

Transport HTTP privé, `Authorization: Bearer <INTERNAL_TOKEN>` d'au moins
32 caractères, comparaison en temps constant. Aucun accès disque par Phoenix.

| Route | Rôle |
| --- | --- |
| `GET /health/live` | processus HTTP vivant, sans authentification ni dépendance au magasin |
| `GET /health/ready` | THP2 lisible, réception du collecteur et publication fraîches, hors drainage |
| `GET /internal/v1/tokens/{mint}/operations` | opérations des heures scellées puis ouvertes, pagination fournisseur |
| `GET /internal/v1/tokens/{mint}/totals?quote` | somme des bougies retenues ; `asOfMs` et garantie de création explicites |
| `GET /internal/v1/wallets/{w}/buys` | achats dont `trader` est le wallet (un achat via routeur reste à son `trader`, le routeur ; son `recipient` nomme le wallet qui a reçu les tokens, voir API.md « Opération ») |
| `GET /internal/v1/wallets/{w}/operations` | achats et ventes, également utilisé par les fonctions hébergées |
| `GET /internal/v1/volume/search` | volumes en devise native depuis les bougies THP2 |
| `GET /internal/v1/events?after_seq&limit[&type][&market]` | publication live volatile, `publishSeq` croissant dans un processus ; `market=true` ajoute `market` (réserves après la ligne, frais, signataire) aux trades, absent par défaut (les événements de pool l'ont toujours) ; sans `type` (ou `trade`) les trades seuls, au format inchangé ; `type=poolEvent` les événements de pool seuls (`{"type":"poolEvent","kind","code",…}`, gardés 20 000 au plus contre 10 000 trades) ; `type=all` les deux, fusionnés. Trades et événements partagent la numérotation : une page filtrée saute des numéros, `scannedSeq` dit jusqu'où le filtre a tout vu |

## Historique

Chaque requête ouvre une connexion THP2 en lecture seule et un instantané de
l'index. Les lectures utilisent `token_blocks`, `token_curves`, `blocks`, `addrs.bin` et les
bougies existantes. Les listes wallet lisent en plus, pour chaque heure scellée,
`hours/<heure>/wallets.t2` : les positions des lignes du wallet et, pour un
wallet actif, une copie de ses lignes, écrits par le collecteur au scellement
(voir DESIGN.md, « Stockage v2 »). Sans fichier à la révision courante de
l'heure, elles parcourent tous les blocs de l'heure, avec le même résultat.
Aucune table `operations`, `canonical_trades`, `slot_proofs`, `minute_volume`
ou `token_totals` n'est créée.

`order.ord` est une chaîne `heure:ligneFournisseur:indexBreakdown`, triée par
ses composantes numériques. L'identité
vient de cette position et du type de source, sans signature. Une réparation
live → archive peut modifier ces positions et les identités. Les curseurs de
listes sont liés au périmètre, à la fenêtre et à la révision de contenu de
l'heure (nom, lignes, blocs, reçu) : une réparation les expire, la
recompression des fichiers non. `409 cursor_expired` impose de recommencer la
pagination. Les
curseurs du contrat 1 reçoivent `400 invalid_cursor`.

**Ordre on-chain (ajout compatible au contrat 3).** `order` de chaque
opération porte aussi `txIndex`, `eventIndex`, `blockTimeMs` et `flags`, lus
dans `order/<heure>/order.t2` quand ce fichier est courant
(`order_revision` = lignes actuelles de l'heure) ; sinon `null` et
`flags: ["unknownNotCovered"]` (heure ouverte, pas encore ordonnée, réparée).
`tokens/{mint}/operations`, `wallets/{w}/buys` et `wallets/{w}/operations`
acceptent `order=provider` (défaut) ou `order=chain` : tri par
`(slot, txIndex, eventIndex)` à l'intérieur de chaque heure ordonnée, inconnus
en dernier dans leur slot, puis `(ligne, op)` ; une heure sans `order.t2`
courant reste en ordre fournisseur. La réponse porte `sort`. Le curseur
`order=chain` contient en plus la position on-chain et l'état trié ou non de
son heure : une heure ordonnée entre deux pages garde l'ordre fournisseur
jusqu'à la fin de la pagination ; un `order.t2` de l'heure du curseur qui
n'est plus courant donne `409 cursor_expired`. Règles détaillées :
[API.md](API.md#ordre-on-chain). La gateway transmet `order`.

`with_checks=true` (opérations d'un token ou d'un wallet, `totals`,
`volume/search`) ajoute `coverage.checks`, calculé par heure scellée
(`derived/<heure>/checks.t2`, écrit par `thp2-derived fill`) ; absent sans le
paramètre, et `coverage.complete` n'en dépend jamais. Définitions :
[FUNCTIONS.md](FUNCTIONS.md#vérifications-de-complétude-coveragechecks). La
gateway transmet `with_checks`.

`volume/search` décode les bougies journalières des tokens concernés. Pour une
fenêtre de moins de 24 h, seuls les tokens ayant des lignes dans une heure de la
fenêtre, ou l'heure qui la précède ou la suit, sont décodés ; à partir de 24 h,
tous les tokens des jours couverts le sont. `coverage.normalizationSkipped` et
le `complete: false` qu'il entraîne ne comptent donc que les bougies de ces
tokens, pas celles de tous les tokens du jour.

`signature` est une chaîne tant que le sidecar THP2 la conserve, puis `null`.
Le collecteur le supprime deux heures après la fin de l'heure. Ni les prix ni
les montants ne sont recalculés à partir d'une signature.

`finality` devient
`{status: "provider_reported", method: "provider_archive_policy", independentlyVerified: false}`.
Il ne certifie plus une transaction finalisée par un RPC. Le flux live précède
la publication de l'archive. Le contrôle a posteriori reste
`history2 compare-archive` ; le contrôle d'une heure n'est pas une preuve pour
toutes les heures futures.

Les listes, cumuls et volumes lisent les heures scellées puis les heures
ouvertes indexées (voir [Heures ouvertes](#heures-ouvertes)). Une fenêtre qui
dépasse `max(sealedUntilMs, liveUntilMs)` est incomplète ; le client doit
demander `allow_partial=true` ou réessayer. La couverture expose
`sealedUntilMs`, `liveUntilMs`, `unsealed`, `provisional`, `retentionHorizonMs`,
les heures absentes, les `gaps` du collecteur et les erreurs de normalisation
rencontrées.
Pour `wallets/{w}/buys` et `wallets/{w}/operations`, `normalizationSkipped`
(et donc `complete`/`partial`/`provisional`) ne compte que les opérations
achat/vente **de ce wallet** rejetées par la normalisation : trader et action
`buy`/`sell` lus dans le `breakdown` brut, horodatage dans la fenêtre (ou
absent), après le curseur et jusqu'à la dernière opération renvoyée par la page
(toute la fenêtre restante sur la dernière page). Une opération malformée d'un
autre trader, même dans la même ligne ou le même bloc, ne rend pas la page du
wallet incomplète. La règle est la même pour les heures scellées, lues par
`wallets.t2` ou par les blocs, et pour les heures ouvertes. La reconstruction
des fichiers ne change donc ni ce décompte ni les pages. Les listes par token comptent toutes
les opérations rejetées des lignes du token parcourues.
Les anciens compteurs de finalité sont retirés.

Pendant la collecte automatique, les heures manquantes dans la rétention ou
les trous en attente de réparation répondent `503 history_preparing`, avec
`detail.message`, `detail.retryAfterSeconds: 30` (1 si seule la bordure live
de ≤ 2 s manque), `detail.coverage`,
`Retry-After: 30` et `Cache-Control: no-store`. La gateway conserve ce corps.
`allow_partial=true` permet de lire les données disponibles avec `partial: true`,
y compris sur les cumuls. Les réponses de couverture incluent `preparing`,
`availableFromMs` et, s'il existe, le dernier état `ingestion` du traitement.
`retentionHorizonMs` décrit la fenêtre de rétention configurée, et non la
première archive déjà importée. Les périodes hors rétention et les autres
incomplétudes continuent de répondre `409 partial_coverage`.

Sur un magasin collecté automatiquement, la fenêtre par défaut des opérations
s'arrête à `liveUntilMs` quand l'index des heures ouvertes est disponible, sinon
au début de l'heure courante. Le curseur porte sa fenêtre, si bien qu'une
fenêtre par défaut qui avance ne casse pas la pagination. Elle ne recule pas silencieusement si la
conversion prend du retard. Une période entièrement disponible reste servie
pendant le rattrapage du reste de l'historique.

## Heures ouvertes

Le collecteur écrit chaque heure dans `live/<heure>.jsonl.zst` (une trame zstd
par seconde), puis `history2` la scelle à fin + 3 min 30 s à partir de ce même
fichier, avec les mêmes `_liveLine`. `token-api` indexe en mémoire, sur un
thread dédié, les trames complètes des journaux non scellés (au plus les 6 plus
récents) : postings par mint et par wallet trader d'un achat ou d'une vente
(même règle que `wallets.t2`), et bougies par minute calculées par le même code que l'index
scellé. Rien n'est écrit sur disque. Les lignes sont décodées à la demande, et
un cache borné à 128 Mio partage les trames récentes entre requêtes.

* **Fusion.** Une heure présente dans l'instantané scellé est toujours lue
  scellée. Sinon, l'heure ouverte est lue depuis son journal. L'ordre reste
  `(heure, ligne, op)`, y compris avec `order=chain` (pas d'`order.t2` pour une
  heure ouverte) ; dans une heure ouverte, les lignes du journal sont
  déjà dans cet ordre, et la lecture s'arrête à la fin de la page. Un journal
  déplacé dans `live/sealed/` reste servi 60 s après le scellement, pour une
  requête dont l'instantané le précède ; le collecteur le supprime 2 h après
  la fin de l'heure.
* **Couverture.** `liveUntilMs` est la valeur de `live/last_rx` lue avant un
  parcours qui a atteint la fin de chaque journal. Le collecteur l'écrit après
  chaque flush, donc toutes les lignes reçues jusque-là sont indexées. Si le
  collecteur s'arrête, `liveUntilMs` cesse d'avancer et la fin de fenêtre
  devient incomplète. Une heure ouverte illisible (trame corrompue), trop
  ancienne pour l'index ou absente apparaît comme `hour not available`. Une
  erreur de l'indexeur retire toutes les heures ouvertes de la couverture.
  `provisional: true` : les événements tardifs restent possibles, comme dans
  l'heure scellée qui les recevra.
* **Curseurs.** Sur une heure ouverte, la génération est `live`. Elle reste
  acceptée après le scellement si le reçu de l'heure indique la source journal
  (`(hour, _liveLine)`) : mêmes lignes, même ordre. Les lignes de la fenêtre de
  passage (horodatées avant `handoff_ms`) ne sont jamais servies depuis l'heure
  ouverte : l'archive précédente les contient normalement, et le scellement
  écarte celles qu'il y trouve. Si le scellement en garde (`handoff_window_kept
  > 0` dans le reçu, absent sur un ancien reçu), un curseur `live` sur l'heure
  de passage reçoit `409 cursor_expired`. Un journal réécrit après crash garde
  ses lignes et est réindexé.
* **Réparation.** Une heure touchée par un trou de collecte est remplacée, une
  fois scellée, par l'archive PumpAPI, dont la numérotation (`_archiveLine`) et
  donc `ord`/`id` diffèrent. Tout curseur sur cette heure, `live` ou scellé,
  reçoit `409 cursor_expired`. Les opérations déjà lues depuis le journal
  peuvent différer de l'archive (`history2 compare-archive`). Comme le trou est
  enregistré dans `gaps`, ces lectures avaient `complete=false`, sauf pour la
  partie antérieure au trou, lue quand elle était complète. Le client doit donc
  traiter `provisional` comme révisable et relire après `cursor_expired`.
* **Lignes du direct gardées au rescellement.** Quand une heure scellée
  depuis le direct (WebSocket) est réimportée depuis l'archive du
  fournisseur (réparation d'un trou, patch de la chaîne), les lignes que le
  direct avait et que l'archive n'a pas sont gardées : elles suivent les
  lignes de l'archive et du patch (`_archiveLine` après eux), avec
  `"_repairedFrom": "live"` (aucun autre champ nouveau). Une ligne est « dans
  l'archive » si l'archive a une ligne du même pool, bloc et signataire et de
  même signature, ou, quand le magasin a perdu les signatures (après 2 h),
  de même `txIndex`, même sorte d'action et des montants à 3 % près (les deux
  règles de montants du fournisseur). Une ligne qu'un patch de la chaîne a
  aussi n'est pas gardée deux fois. `source-report.json` compte
  `live_rows_kept`. Le journal scellé d'une heure qui attend une réparation de
  trou est gardé jusqu'à elle (3 jours au plus) au lieu de 2 h.
* **Lignes réparées depuis la chaîne.** `history2 chain-backfill` (ou, heure par heure, `chain-repair`) ajoute à une
  heure scellée des trades que PumpAPI n'a jamais envoyés (transactions
  ré-atterries après un slot sauté, premier trade des mints froids au
  redémarrage du 21 novembre ~14:44:57 UTC), au format exact des lignes
  PumpAPI, avec `"_repairedFrom": "chain"` (aucun autre champ nouveau).
  Elles viennent de `live/relanded/<heure>.jsonl`, lu par chaque import
  d'archive de l'heure après ses lignes : leur `_archiveLine` suit la dernière
  ligne de l'archive (stable tant que le fichier ne change pas ; il ne fait
  que grandir). L'heure est rescellée par une demande `<heure> chain:<sha8>`
  de `live/repair_requests`, faite une fois par heure à la fin d'un passage,
  même pour une heure pas encore stockée (le scellement attend qu'elle le
  soit), et marquée faite dans `live/repaired` par l'import qui a lu ce
  patch-là seulement (un patch écrit pendant l'import garde sa demande) : même
  effet qu'une réparation (`ord`/`id` revus, `409 cursor_expired`). Le reçu
  de l'heure porte `chain_patch: {rows, sha256}`. Les lignes fantômes à
  l'origine sont retirées par l'import qui lit le patch : une ligne de
  l'archive de même `(signature, poolId)` qu'une ligne du patch mais d'un
  autre `block` n'est pas scellée (`chain_phantoms_dropped` dans
  `source-report.json`), indépendamment de `order.t2`. Sans patch, quand
  PumpAPI a envoyé à la fois le fantôme d'un slot sauté et la copie
  ré-atterrie (même signature, autre slot), les deux lignes sont gardées,
  chacune avec son `tx.id` ; le fantôme est marqué `notFinalized` par
  `order-hours`.
  **`tx.id`** (`withTx`) regroupe par `(signature, slot)` et n'est stable
  que tant que l'heure n'est pas rescellée : un rescellement ou un nouveau
  calcul de `tx.t2` peut le changer. Un patch invalide est
  écarté (journalisé) et l'heure importée sans lui ; un scellement qui échoue
  avec le patch est refait sans lui.
* **Réimport des heures passées.** `history2 rebuild-hours` demande de
  réimporter depuis leur archive des heures déjà scellées (ligne
  `<heure> rebuild:<id>` de `live/repair_requests`, marquée faite dans
  `live/repaired` par l'import qui la sert), pour que ce que l'import produit
  aujourd'hui existe aussi pour le passé. Même import et même effet qu'une
  réparation (patch de la chaîne et lignes du direct gardés, `ord`/`id`
  revus, `409 cursor_expired`), jamais pour une heure hors de la rétention.
  Ces demandes passent après le scellement du direct et les réparations de
  trous et de patchs, une à la fois et espacées
  (`TOKEN_HISTORY_REBUILD_MIN_GAP_S`, 120 s par défaut) : voir
  [DEPLOY.md](DEPLOY.md#réimport-des-heures-passées-rebuild-hours).
* **Coût.** Les heures ouvertes n'ajoutent pas de requête SQLite : la lecture
  SQLite est la même que pour la seule fenêtre scellée. Chaque
  trame décodée hors cache compte comme un bloc dans la limite de 4096 et dans
  le budget de 5 secondes (`workCost.journalFramesDecoded`). Une page de
  l'heure ouverte s'arrête dès qu'elle est pleine, donc un token récent coûte
  quelques trames. Un wallet très actif lu sur une heure ouverte complète peut
  décoder jusqu'à une trame par seconde de l'heure. `volume/search` additionne
  les bougies en mémoire des heures ouvertes et ne résout les adresses des mints
  scellés que si une heure ouverte entre dans la fenêtre : la lecture SQLite
  reste la même. La mémoire est d'environ 60 Mo par heure indexée, au débit de
  ~1 M lignes/heure.

## Publication et signaux

Le service lit les nouvelles trames complètes des journaux existants. Au
premier démarrage, il saute les trames déjà complètes ; une trame partielle
est reprise à son début quand elle est terminée. Une réécriture de journal
est sautée et retire les garanties de cumul. Les positions sont en mémoire.

Le tampon conserve au plus 10 000 événements et 32 Mio de JSON. Il n'est pas
durable. `events` renvoie `headSeq`, `oldestSeq`, `gap`, `streamLosses` et
`durable: false`. Après redémarrage ou dépassement du tampon, Phoenix signale
une indisponibilité et se recale à `headSeq` sans replay. La séquence du nouveau
processus commence à l'heure Unix en millisecondes multipliée par 1000 ; un
recul d'horloge est également traité comme une resynchronisation.

Les événements gardent `signalEligible`, `sinceCreationComplete` et
`cumulativeQuoteRawAfter`. Un cumul live est connu seulement si ce processus a
observé la création du mint dans cette devise, puis toutes ses opérations sans
interruption détectée. Un trou, une erreur de lecture, une normalisation
incomplète, un collecteur périmé ou une interruption du lecteur de plus de
30 secondes retire la garantie. L'éligibilité exige une réception live récente
par défaut de 30 secondes. Au-delà de 100 000 cumuls suivis en mémoire, les
cumuls sont réinitialisés ; les événements de trades continuent.

**Limites assumées :** pas de cumul durable depuis création après redémarrage,
pas de garantie historique après purge de la création, pas de franchissement
live garanti pour les tokens créés avant le démarrage de ce lecteur. Les
abonnements concernés restent incomplets et ne déclenchent pas de faux signal.
Un abonnement ciblé peut toujours déclencher immédiatement si les bougies
scellées couvrent sa création et dépassent déjà son seuil.

Codes : `400` paramètre ou USD indisponible, `409 partial_coverage` ou
`cursor_expired`, `429 query_work_limit`, `503 storage_busy` / stockage absent.
Les fonctions hébergées suivent les mêmes règles. Le décodage des blocs
est borné à 4096 lectures (blocs, trames de `wallets.t2` et trames de journal)
et à un budget de travail de 5 secondes contrôlé entre lectures. Cela n'est
pas une garantie de latence. `workCost` d'une page : `blocksRead`,
`journalFramesDecoded`, `walletFileHours` et `walletFramesRead`.
