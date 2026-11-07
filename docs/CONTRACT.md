# Contrat interne Rust → Phoenix (`/internal/v1`)

Le contrat courant est **2**, annoncé par `X-Contract-Version: 2`. Les chemins
restent `/internal/v1`. `GET /internal/v1/contract` renvoie
`{contract: 2, compatible: [2], storage: "THP2", order: "provider_hour_line_operation"}`.
La gateway accepte seulement 2. Le contrat 1, qui promettait des preuves RPC et
un ordre canonique, n'est plus servi. Mettre Rust et Phoenix à jour pendant la
même coupure ; une version incompatible reçoit `502 upstream_contract_mismatch`.

Transport HTTP privé, `Authorization: Bearer <INTERNAL_TOKEN>` d'au moins
32 caractères, comparaison en temps constant. Aucun accès disque par Phoenix.

| Route | Rôle |
| --- | --- |
| `GET /health/live` | processus HTTP vivant, sans authentification ni dépendance au magasin |
| `GET /health/ready` | THP2 lisible, réception du collecteur et publication fraîches, hors drainage |
| `GET /internal/v1/tokens/{mint}/operations` | opérations des heures scellées, pagination fournisseur |
| `GET /internal/v1/tokens/{mint}/totals?quote` | somme des bougies retenues ; `asOfMs` et garantie de création explicites |
| `GET /internal/v1/wallets/{w}/buys` | achats dont `trader` est le wallet |
| `GET /internal/v1/wallets/{w}/operations` | achats et ventes, également utilisé par les fonctions hébergées |
| `GET /internal/v1/volume/search` | volumes en devise native depuis les bougies THP2 |
| `GET /internal/v1/events?after_seq&limit` | publication live volatile, `publishSeq` croissant dans un processus |

## Historique

Chaque requête ouvre une connexion THP2 en lecture seule et un instantané de
l'index. Les lectures utilisent `token_days`, `wallet_days`, `blocks`,
`addrs.bin` et les bougies existantes. Les listes wallet utilisent en plus
`wallet_trades`, un index d'ordre et de position par wallet maintenu par le
collecteur (voir DESIGN.md). Sans cet index à jour pour la fenêtre, elles
gardent le parcours des blocs. Aucune table `operations`, `canonical_trades`,
`slot_proofs`, `minute_volume` ou `token_totals` n'est créée.

`order.ord` est une chaîne `heure:ligneFournisseur:indexBreakdown`, triée par
ses composantes numériques. `txIndex` et `eventIndex` sont retirés. L'identité
vient de cette position et du type de source, sans signature. Une réparation
live → archive peut modifier ces positions et les identités. Les curseurs de
listes sont liés au périmètre, à la fenêtre et à la révision du fichier de
l'heure ; `409 cursor_expired` impose de recommencer la pagination. Les
curseurs du contrat 1 reçoivent `400 invalid_cursor`.

`signature` est une chaîne tant que le sidecar THP2 la conserve, puis `null`.
Le collecteur le supprime deux heures après la fin de l'heure. Ni les prix ni
les montants ne sont recalculés à partir d'une signature.

`finality` devient
`{status: "provider_reported", method: "provider_archive_policy", independentlyVerified: false}`.
Il ne certifie plus une transaction finalisée par un RPC. Le flux live précède
la publication de l'archive. Le contrôle a posteriori reste
`history2 compare-archive` ; le contrôle d'une heure n'est pas une preuve pour
toutes les heures futures.

Les listes et les cumuls historiques s'arrêtent aux heures scellées. Une
fenêtre qui les dépasse est incomplète ; le client doit demander
`allow_partial=true` ou attendre le scellement. La couverture expose
`sealedUntilMs`, `unsealed`, `retentionHorizonMs`, les heures absentes, les
`gaps` du collecteur et les erreurs de normalisation rencontrées.
Pour `wallets/{w}/buys` et `wallets/{w}/operations`, `normalizationSkipped`
(et donc `complete`/`partial`) ne compte que les opérations achat/vente **de
ce wallet** rejetées par la normalisation, entre le curseur et la fin de la
page. Une opération malformée d'un autre trader, même dans la même ligne ou le
même bloc, ne rend plus la page du wallet incomplète. Les listes par token
gardent le décompte de toutes les lignes parcourues.
Les anciens compteurs de finalité sont retirés.

Pendant la collecte automatique, les heures manquantes dans la rétention ou
les trous en attente de réparation répondent `503 history_preparing`, avec
`detail.message`, `detail.retryAfterSeconds: 30`, `detail.coverage`,
`Retry-After: 30` et `Cache-Control: no-store`. La gateway conserve ce corps.
`allow_partial=true` permet de lire les données disponibles avec `partial: true`,
y compris sur les cumuls. Les réponses de couverture incluent `preparing`,
`availableFromMs` et, s'il existe, le dernier état `ingestion` du traitement.
`retentionHorizonMs` décrit la fenêtre de rétention configurée, et non la
première archive déjà importée. Les périodes hors rétention et les autres
incomplétudes continuent de répondre `409 partial_coverage`.

Sur un magasin collecté automatiquement, la fenêtre par défaut des opérations
s'arrête au début de l'heure courante. Elle ne recule pas silencieusement si la
conversion prend du retard. Une période entièrement disponible reste servie
pendant le rattrapage du reste de l'historique.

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
Les fonctions hébergées gardent `queryCost.sqliteSteps` ; le décodage des blocs
est également borné à 4096 lectures et à un budget de travail de 5 secondes
contrôlé entre blocs. Cela n'est pas une garantie de latence.
