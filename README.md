# Historique local Pump.fun / PumpSwap

> **API V1 (service)** : conception, avancement et limitations dans
> [docs/DESIGN.md](docs/DESIGN.md) ; API publique [docs/API.md](docs/API.md) ;
> contrat interne [docs/CONTRACT.md](docs/CONTRACT.md) ; déploiement, mise à jour,
> rollback et reprise [docs/DEPLOY.md](docs/DEPLOY.md). Composants : `src/serve/` +
> `src/bin/token-api.rs` (Rust), `gateway/` (Phoenix), `dashboard/` (Next + Convex).
> `token-api` lit désormais THP2 en lecture seule, sans copie `serve.sqlite` ni
> vérification RPC. Contrat 2 et limites des signaux : [docs/CONTRACT.md](docs/CONTRACT.md).

Collecteur et commandes Rust autonomes. Le RPC fournit les blocs finalisés ; SQLite
conserve uniquement les trades Pump.fun/PumpSwap et leurs bougies. Les autres DEX
ne sont pas indexés. Un routeur est pris en compte lorsqu'il appelle un de ces
deux programmes.

Ce projet ne lance ni `state-live`, ni collecteur de shreds, ni service sur Contabo.
Il ne télécharge aucun snapshot et ne nécessite aucun état de comptes Solana local.

Le besoin précisé ensuite est de simuler une entrée et un TP/SL sur plusieurs
semaines déjà écoulées. Le [contrat de données](DATA_REQUIREMENTS.md) détaille
les réserves, frais et événements supplémentaires à conserver : le prototype
actuel de courbes ne suffit pas encore à cette simulation.

## Démarrer sur cette machine

Depuis ce répertoire :

```sh
cargo build --release
mkdir -p data

# Nouvelle base : petit échantillon, un appel au plus toutes les deux secondes.
./target/release/token-history ingest --db data/history.sqlite \
  --recent-slots 64 --max-blocks 20 --interval-ms 2000

# Reprise : ne pas redonner recent-slots.
./target/release/token-history ingest --db data/history.sqlite \
  --max-blocks 100 --interval-ms 2000

./target/release/token-history status --db data/history.sqlite
```

Le worktree contient déjà un petit échantillon dans `data/history.sqlite`, ignoré
par Git. Utiliser la commande de **reprise** avec cette base, ou un autre fichier
pour commencer une collecte distincte.

Pour une fenêtre historique précise, remplacer `--recent-slots` par
`--start-slot N` et éventuellement `--end-slot N`. Le RPC doit conserver ces blocs.
`--follow` répète les lots, attend 30 secondes lorsque la collecte a rejoint la
tête et s'arrête sur une erreur persistante. Aucun service permanent n'est installé.

Le RPC par défaut est `https://api.mainnet-beta.solana.com`. Pour en changer,
utiliser `TOKEN_HISTORY_RPC` dans l'environnement du processus, ou `--rpc URL`.
Préférer l'environnement pour une URL contenant une clé. L'URL n'est ni enregistrée
dans SQLite ni affichée dans les erreurs de transport. Aucun secret n'est embarqué.

Le rythme par défaut est un appel toutes les 500 ms ; les exemples sont plus lents
pour ménager le RPC public. Ce rythme **ne garantit pas de suivre le réseau**.
Le retard accepté n'élimine pas le besoin d'un débit d'acquisition moyen suffisant.
Les réponses HTTP 429 déclenchent un recul borné ; après cinq essais, la commande
sort avec une erreur et le curseur permet de reprendre. Une autre source peut être
utilisée sur la même base si elle a le même genesis et les mêmes blocs finalisés.

## Volumes et courbes

Les bornes sont des timestamps Unix UTC alignés à la minute, intervalle
`[since, until)`. Une requête couvre au plus 31 jours. Les unités de volume sont
celles du token de cotation, **pas des dollars**. La cotation par défaut est SOL
via son identifiant wSOL. Les autres devises restent séparées.

Exemples sur l'échantillon laissé dans ce worktree :

```sh
./target/release/token-history top --db data/history.sqlite \
  --since 1793799540 --until 1793799600 --min-volume 0.1 --limit 20

./target/release/token-history curve --db data/history.sqlite \
  --mint GJam2w9yczvryb19MawYw7kejTdDBCWMphoUPXYzpump \
  --since 1793799540 --until 1793799600 --bucket-secs 60
```

`top` additionne les volumes d'un mint sur ses pools dans **une seule devise**.
`curve` retourne OHLC, volumes et nombre de trades, séparément pour chaque pool.
`--quote MINT` choisit une autre devise. Les buckets sont des multiples de 60 s,
jusqu'à un jour ; les bornes doivent aussi s'aligner sur le bucket. Une réponse
contient au plus 10 000 bougies. Une minute sans trade ne produit pas de bougie.
Le prix est le rapport entre les quantités de l'événement, sans conversion USD,
sans estimation de capitalisation et sans reconstruction du prix marginal du pool.

Chaque réponse inclut l'état de la collecte et le plus ancien bloc conservé.
Une fenêtre demandée au-delà de cette couverture reste partielle. Les compteurs
`cursor.blocks` et `cursor.trades` sont cumulés depuis le début, même après purge.
L'annuaire couvre les tokens effectivement échangés pendant la collecte ; il
n'inclut pas les tokens sans trade, leurs noms, leurs images ou leurs détenteurs.

## Données et reprise

`rpc.rs` acquiert des blocs avec `getBlocks` et `getBlock`, encodage JSON complet,
commitment `finalized`, versions de transaction jusqu'à v1. Un bloc complet doit
transiter par la machine : le RPC standard ne filtre pas `getBlock` par programme.
Les blocs bruts ne sont pas conservés pendant la collecte normale.

`decode.rs` lit les événements des programmes connus, y compris les auto-CPI,
les appels via routeur, les swaps multi-hop et les achats suivis d'un burn.
Il vérifie le programme émetteur, les appels réussis et les échecs de leurs
ancêtres. Les transactions échouées sont exclues. L'événement présent à la fois
dans les logs et dans une instruction CPI est compté une seule fois. Les quantités
viennent des événements, jamais des différences nettes de soldes d'un wallet.
Les métadonnées de soldes servent à identifier les mints, les coffres et les décimales.

Les routes multi-hop peuvent avoir des comptes utilisateur intermédiaires nuls.
Pour PumpSwap, les groupes de comptes supplémentaires
`base mint, quote mint, pool, base vault, quote vault` sont validés contre les
propriétaires et les mints des coffres dans les métadonnées. Pour Pump.fun, la
bonding curve est dérivée du mint et doit figurer parmi les comptes de l'instruction.

Un bloc, ses trades, ses bougies et le curseur sont écrits dans une seule
transaction SQLite. Les identités sont `(slot, index de transaction, index d'événement)`.
Le rejeu d'un bloc conservé au même hash ne réinsère rien. Le lien parent/hash du
bloc suivant doit correspondre au dernier bloc écrit. Un résultat `getBlocks`
vide ne suffit pas à avancer durablement le curseur : le prochain bloc doit
confirmer le lien de parenté. La collecte est limitée à 4 096 slots examinés par lot.

Un bloc indisponible, des logs tronqués, une instruction inconnue, des métadonnées
insuffisantes ou une incohérence de décodage arrêtent la collecte avant ce bloc.
Il faut corriger le décodeur ou changer de RPC, puis reprendre. Cette stratégie
préfère un retard visible à un trou silencieux. Elle ne constitue pas une preuve
indépendante de consensus : ce prototype fait confiance aux résultats finalisés du RPC.

## Stockage et limites

Les adresses sont des clés binaires internées par instrument. Les signatures
occupent 64 octets ; chaque quantité brute est un entier non signé de 64 bits,
stocké dans un BLOB de 8 octets little-endian. Les index donnent accès aux trades
par instrument et position dans la chaîne. Les décimales supportées vont de 0 à 18.
Les bougies d'une minute utilisent `f64` : adaptées à l'affichage et aux classements,
elles ne sont pas une comptabilité exacte. Les quantités brutes restent exactes.

La rétention automatique vaut 21 jours, relativement au dernier bloc traité.
Elle supprime les vieux blocs et leurs trades par lots de 500, puis les bougies
et les instruments devenus inutiles. Les pages libérées sont réutilisées.
Une purge peut donc nécessiter plusieurs lots pour rattraper un retard important.

```sh
./target/release/token-history ingest --db data/history.sqlite \
  --max-blocks 100 --retention-days 21 --max-db-gib 8

# Une tranche de purge manuelle, borne UTC alignée à la minute.
./target/release/token-history prune --db data/history.sqlite --before 1793799540
```

Le budget SQLite par défaut est de 8 Gio, réglable avec `--max-db-gib`. Il borne
le fichier principal, pas la totalité des fichiers temporaires, du WAL ou de la
mémoire du processus. Le cache SQLite vise 32 Mio ; une réponse RPC est limitée
à 64 Mio et un seul bloc est décodé à la fois. Le JSON décodé consomme davantage
que sa taille réseau. Un disque plein doit produire une erreur, pas sauter un bloc.
`status` distingue la taille allouée et les pages réutilisables. Pas de `VACUUM`
complet pendant la collecte.

Les 30–40 Go pour plusieurs semaines restent un objectif à mesurer. Le petit
échantillon disponible ne permet d'établir ni la croissance quotidienne, ni la
latence avec des index dépassant la RAM, ni le débit durable du RPC public.
Les programmes et leurs formats évoluent : les cas testés ne prouvent pas une
couverture exhaustive de toutes les routes Pump.

## Fournisseur local futur

`model::FinalizedBlock` et `Trade` forment l'interface Rust entre acquisition et
stockage. Un adaptateur `state-live` pourra produire ces mêmes blocs ordonnés et
appeler `Store::commit`. Il devra fournir les **résultats finalisés**, l'ordre réel
des événements, les hashes et les quantités exactes. L'API de consultation n'a
pas besoin de connaître leur provenance. Le stockage actuel ne remplace pas les
données d'un bloc déjà importé : comparer les fournisseurs avant de basculer.

Les commandes JSON sont la première interface de consultation ; aucun serveur
HTTP ou frontend n'est lancé dans ce MVP.

## Vérifier et reproduire un cas

```sh
cargo test --locked
cargo test --locked -p pump-decode
cargo fmt -- --check

# Capture réseau bornée, un seul bloc finalisé, refuse d'écraser un fichier.
cargo run --example capture_block -- 465321835 data/block-465321835.json

# Import hors ligne, à utiliser uniquement pour un bloc dont la finalité est connue.
./target/release/token-history import-block --db data/offline.sqlite \
  --file data/block-465321835.json --slot 465321835 \
  --genesis 5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d
```

Les fixtures `tests/fixtures/mainnet-*.json` contiennent une sélection de transactions
réelles des blocs indiqués, avec leurs métadonnées intactes. Le champ
`original_transaction_indices` conserve leur position d'origine. Ces fichiers
réduits servent aux tests du décodeur, **pas à compléter une base de production**.
Les tests qui réutilisent les anciennes fixtures de `pump-decode` reconstruisent
une enveloppe RPC et des décimales synthétiques ; ils sont distincts des captures
réseau de novembre 2026.

Validation locale du 4 novembre 2026 : compilation optimisée réussie, 16 tests
du prototype et 4 tests de `pump-decode` réussis, formatage et diff vérifiés.
Clippy n'est pas installé dans le toolchain de cette machine.
La collecte bornée a enregistré 20 blocs consécutifs, du slot 465321835 au
465321854, avec 984 trades extraits et 179 instruments. Le binaire optimisé a
exécuté `status`, `top` et `curve` sur cette base ; les sorties sont dans
`data/status.json`, `data/top.json` et `data/curve.json`. La collecte est arrêtée
après cet essai et reprendra au slot 465321855. Ces blocs ne couvrent que quelques
secondes de chaîne : aucun débit durable ou budget sur plusieurs semaines n'en
est déduit.

## Exploration PumpAPI et budget de 30 Go

L'[audit réel de deux heures](audits/pumpapi/README.md) documente l'accès aux
archives, les limites d'ordre/agrégation et le stockage mesuré. Le binaire Rust
`pumpapi-audit` produit des segments compressés et un index expérimental par token.
Ces données restent séparées de la base de trades finalisés : elles ne satisfont
pas encore le contrat de simulation. Le format testé dépasse le budget de 30 Go
extrapolé à 21 jours ; aucun rattrapage massif n'est lancé.

Le [format binaire expérimental THP1](audits/packing/README.md) recompacte ces
mêmes données sans retrait supplémentaire de champs. `pumpapi-pack pack` vérifie
chaque bloc par décodage complet ; `pumpapi-pack query` relit les événements par
mint. Les tailles et limites de cette seconde expérience sont documentées.

## Import de deux journées PumpAPI

`pumpapi-backfill` lit des manifestes journaliers déjà téléchargés et exige les
24 heures de chaque jour. Il traite au plus 48 heures par répertoire. Les archives
viennent exclusivement de `https://replay.pumpapi.io/`. Trois traitements locaux
peuvent avancer en parallèle ; un seul téléchargement est actif à la fois.

```sh
cargo build --release --manifest-path token-history/Cargo.toml \
  --bin pumpapi-pack --bin pumpapi-backfill

token-history/target/release/pumpapi-backfill \
  token-history/data/pumpapi-2026-11-02_03 \
  token-history/data/source-audit/pumpapi-manifest-2026-11-02.json \
  token-history/data/source-audit/pumpapi-manifest-2026-11-03.json

token-history/target/release/pumpapi-backfill status \
  token-history/data/pumpapi-2026-11-02_03
```

La même commande reprend un import interrompu. Un verrou empêche deux importeurs
d'écrire dans le même répertoire. Les heures terminées sont vérifiées avant d'être
réutilisées ; une heure incomplète est retraitée. Un téléchargement complet peut
être réutilisé après contrôle de son empreinte. Les retries réseau sont bornés.

Chaque heure dans `hours/YYYY-MM-DD-HH/` contient les données `events.thp.zst`,
l'index `index.sqlite`, le rapport de filtrage et `receipt.json` avec la provenance
et les empreintes SHA-256. L'import direct applique exactement la même projection
que l'audit : toutes les actions `pump` et `pump-amm`, dont les migrations et la
liquidité, sans les champs listés dans `source_omitted_fields`. Le détail breakdown
et les champs économiques restent présents. La compression est vérifiée par
redécodage de chaque bloc avant écriture. Les fichiers enregistrés et l'index sont
ensuite contrôlés avant publication de l'heure et suppression de l'archive brute.

Les limites existantes du décodeur et du packeur s'appliquent. L'importeur refuse
les archives annoncées au-delà de 2 Go et garde une réserve de 12 Go sous un plafond
de travail de 30 Go avant de démarrer une nouvelle heure. Les données sont isolées
de la base RPC finalisée. `all_archives_complete` signifie que tous les fichiers
attendus ont été traités, pas que l'exhaustivité des trades sur la chaîne est
certifiée. Les signatures et numéros de ligne sont conservés ; aucune déduplication
sémantique ni réorganisation des transactions sur la chaîne n'est supposée.

## Historique THP2 et flux live (4 novembre 2026)

`history2` remplace l'ancien jeu THP1 : blocs par token, bougies préagrégées
exactes, index des achats/ventes par wallet, signatures conservées 2 h, puis
ingestion continue du WS PumpAPI dans le même magasin `data/thp2/`. Les 48 h
importées occupent 1,57 Go contre 5,27 Go. Mesures, choix et limites :
[audits/thp2](audits/thp2/README.md).
# Fonctions hébergées

Le runtime est funrun v2, en Rust : l'orchestrateur `crates/funrun` et le bac à
sable V8 par compte `crates/funrun-sandbox` (conception : [docs/FUNRUN_V2.md](docs/FUNRUN_V2.md)).
Le SDK et le CLI clients sont un package séparé dans `funrun/sdk/`.
Voir [le contrat et le guide de déploiement](docs/FUNCTIONS.md). L'accès est
désactivé par défaut et activable par compte dans l'administration.
