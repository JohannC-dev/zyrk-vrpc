# Chemin de lecture à froid : file de lecture, plan de fenêtre, lecture anticipée, index des wallets par jour

Quatre optimisations du chemin `ColumnsReader::read_hour` (funrun) et de
`src/pread.rs`. Aucune ne change les données rendues (vérifié octet pour
octet : `crates/history-columns/tests/equivalence.rs`, `tests/read_ahead.rs`,
et l'empreinte SHA-256 des lots du banc `concurrent_cost` sur un vrai store).
Chacune a un interrupteur.

## Interrupteurs (variables d'environnement)

| Variable | Défaut | Effet |
|---|---|---|
| `TOKEN_HISTORY_READ_QUEUE` | on | `off` : chaque lot de lectures lance ses propres threads (8 au plus par lot), comme avant. Coupe aussi la lecture anticipée. |
| `TOKEN_HISTORY_READ_DEPTH` | 8 | Lectures bloquantes en vol au plus, pour tout le processus (1 à 64). |
| `TOKEN_HISTORY_WINDOW_PLAN` | on | `off` : chaque heure est planifiée par ses propres requêtes SQLite, comme avant. |
| `TOKEN_HISTORY_INDEX_PREFETCH` | on | `off` : pas de préchargement des pages du B-tree `blocks` (n'agit qu'avec le plan de fenêtre). |
| `TOKEN_HISTORY_READ_AHEAD` | on | `off` : pas de lecture anticipée des heures suivantes. |
| `TOKEN_HISTORY_READ_AHEAD_HOURS` | 4 | Heures lues en avance au plus. |
| `TOKEN_HISTORY_READ_AHEAD_MB` | 32 | Octets indiqués en avance au plus (Mo). |
| `TOKEN_HISTORY_WALLET_DAYS` | on | `off` : un wallet ouvre chaque heure de la fenêtre, comme avant (l'index par jour n'est pas lu). |
| `TOKEN_HISTORY_BUILD_WALLET_DAYS` | on | Collecteur (`history2 materialize`) : `off` : il ne construit plus les index par jour (ceux déjà là restent lus tant qu'ils sont à jour). |

Les mêmes réglages existent en code : `ColumnsReader::with_options(ReadOptions { .. })`.

## 1. Une file de lecture par processus (`src/read_queue.rs`)

- Ce qui manque au cache (après `preadv2(RWF_NOWAIT)` sur le thread appelant,
  inchangé : une lecture chaude ne touche aucun thread) passe par une seule
  file : un groupe fixe de threads d'E/S, démarré à la première lecture à
  froid, et une seule limite de lectures en vol pour tout le processus.
- Le travail en attente est rangé par appelant (le thread : une exécution
  dans le sandbox) et servi à tour de rôle : un gros lecteur n'affame plus
  un petit ; un appelant seul a toute la profondeur.
- Une lecture bloquante isolée reste faite par l'appelant, avec une place
  prise dans la même limite (sans passage par un autre thread si une place
  est libre).
- Les indications de lecture anticipée (`posix_fadvise(WILLNEED)`) passent
  par la même file, après toutes les lectures en attente, la moitié de la
  profondeur au plus, 64 en attente par appelant au plus.
- Sandbox : le groupe de threads démarre après seccomp ; la liste blanche
  n'a pas changé (`clone` avec `CLONE_THREAD` y était déjà).
  `funrun-sandbox --probe` vérifie que la file lit et envoie une indication
  sous isolation (`read_queue: ok`).
- `posix_fadvise(WILLNEED)` est découpé en morceaux de 128 Kio : Linux ne lit
  qu'une fenêtre de lecture anticipée par appel et ignore le reste.

## 2. Un plan pour toute la fenêtre (`sealed::WindowPlan`, `btree.rs`)

- La transaction du plan lit, pour les heures à venir de la lecture, leurs
  lignes `hours` (une requête) et, pour un token, l'emplacement de tous ses
  blocs (une requête groupée `json_each`), plus l'id de la clé et les trous
  de collecte de la fenêtre. Gardé dans la connexion du pool tant que
  `PRAGMA data_version` ne change pas ; revérifié après l'ouverture des
  fichiers de l'heure. Tout autre cas repasse par l'ancien chemin par heure.
- Les heures d'un token sont planifiées par tranches qui doublent (1, 2, 4…
  heures) : une lecture d'une heure n'en planifie qu'une.
- Avant ces recherches, les pages du B-tree `blocks` qu'elles visiteront sont
  lues en parallèle (simple indication : SQLite les relit lui-même).

## 3. Lecture anticipée des heures suivantes (`ahead.rs`)

- Démarre quand un appelant a lu deux heures de suite de la même portée et
  fenêtre (`after_hour` = heure précédente) ; une lecture d'une heure
  n'envoie rien. Jamais au-delà de la fin de la fenêtre.
- Token : les blocs (et signatures) des heures suivantes.
- Wallet : la fin de `wallets.t2`, puis, à l'appel suivant, le morceau de
  répertoire du wallet, trouvé dans la fin déjà en cache (aucune lecture
  disque, aucun décodage). Les frames de la copie d'un wallet actif ne sont
  connues qu'après décodage : pas lues en avance.
- Seulement des `posix_fadvise(WILLNEED)` exécutés par les threads d'E/S :
  rien n'est décodé en avance ni compté dans `read_ms` à part le choix.

## 4. Index des wallets par jour (`src/wallet_day_index.rs`, `days.rs`)

Une lecture de wallet ouvrait chaque heure de la fenêtre (fin de
`wallets.t2`, puis un morceau de répertoire : deux lectures disque qui
s'attendent) pour apprendre, la plupart du temps, que le wallet n'y est pas.
La lecture anticipée n'aide pas ces heures-là : elle ne part qu'après une
heure rendue, et seulement pour les 4 suivantes.

- Fichier `days/<AAAA-MM-JJ>/wallets.idx`, un par jour UTC : pour chaque
  wallet du jour, les heures du jour où il a des entrées (masque de 24 bits),
  par morceaux zstd de 4 096 wallets, une table des morceaux, puis, pour
  chaque heure couverte, la `content_revision` de l'heure dont il a été tiré.
  Pied de 64 octets : magie `THWD`, version, empreinte SHA-256 des tables.
  Environ 0,8 Mo par jour (631 443 wallets sur un jour réel).
- Lecture : la fin du fichier (tables, gardées par jour dans la connexion),
  puis un morceau : deux lectures au plus. La première heure d'un jour lue par
  un appel charge aussi les index des jours suivants de la fenêtre (32 au
  plus) : leurs fins en un lot de lectures en parallèle, puis les morceaux du
  wallet en un autre. Aucun fichier ne reste ouvert ; avant de répondre pour
  une heure d'un jour, l'appel revérifie une fois le fichier de ce jour
  (inode, taille, date).
- Une heure est sautée, sans être ouverte, seulement si l'index couvre cette
  heure à sa révision actuelle (la ligne `hours` du plan) et que le wallet n'y
  a pas d'entrée. Elle rend alors exactement ce que rend la recherche dans
  `wallets.t2` pour un wallet absent : un lot vide (même lot vide incomplet
  sur un trou de collecte, même `after_hour`, `resume_after`, compteurs).
- Tout autre cas repasse par le chemin par heure, pour l'heure ou pour le
  jour, sans erreur : pas d'index, autre version, fichier tronqué ou abîmé,
  heure non couverte, réparée, rescellée ou retirée depuis, erreur de lecture.
- Lecture anticipée : les heures où l'index (déjà chargé) dit le wallet
  absent ne sont plus indiquées ; les 4 heures lues en avance sont celles où
  il est présent.
- Ids : ceux de `wallets.t2` (positions dans `addrs.bin`, qui ne fait que
  grandir ; l'élagage ne retire que les clés de mints et de pools). L'index
  répond pour un id ce que répondent les répertoires dont il est tiré.

Construction (lit les répertoires de `wallets.t2` seulement, jamais les
blocs) :

- Collecteur : après le scellement, quand rien n'attend (comme la
  recompression), un fil à priorité basse (CPU et E/S), jamais attendu,
  construit le jour complet (24 heures stockées, chacune avec un `wallets.t2`
  à jour) le plus récent dont l'index manque ou n'est plus à jour. Un jour
  vérifié n'est pas rouvert tant que les révisions de ses heures et le
  fichier n'ont pas changé ; un essai sans résultat est retenté après 10 min.
- À la main : `history2 build-wallet-days DIR [--workers N] [--force]
  [--partial]`. `--partial` (mesures seulement) indexe aussi les heures d'un
  jour incomplet, marqué partiel dans le fichier.
- Écriture : fichier temporaire, `fsync`, renommage, `fsync` du dossier.
- Coût mesuré : 1,7 s de CPU et ~167 Mo lus par jour (les 24 répertoires).

Cycle de vie :

- rétention (`prune_days`) : le dossier du jour part avec ses heures ;
- `remove-hours`, et toute reconstruction d'un `wallets.t2` depuis les
  blocs (`build-wallet-files`, `upgrade-hours`) : l'index du jour est retiré,
  la maintenance le refait ;
- réparation ou rescellement d'une heure : la révision change, l'index
  n'est plus utilisé pour cette heure, la maintenance le refait ;
- recompression : mêmes révisions, l'index reste valable.

Sandbox : Landlock autorise déjà la lecture de tout le dossier THP2 (donc
`days/`) ; aucun appel système nouveau (`openat`, `statx`, `pread64`,
`preadv2(RWF_NOWAIT)` déjà permis).

## Mesures (store réel de 24 h, `research/slowdisk`)

`research/slowdisk/slowdisk.c` (LD_PRELOAD, mesure seulement) compte les
lectures qui manquent au cache (SQLite compris) et peut ajouter un délai à
chacune ; `research/slowdisk/bench.sh` lance 1, 3 et 7 lecteurs simultanés.

Lectures bloquantes faites une à la fois (à froid, un lecteur) :

| Portée | avant | après |
|---|---|---|
| token le plus actif | 129 | 65 |
| token rare (211 opérations) | 90 | 48 |
| wallet actif (ARu4…) | 103 | 59 |
| wallet rare (FFWM…) | 102 | 62 |

Requêtes SQLite par heure lue (`wallet_cost`, feature `profile`, premier
passage) : 17,8 → 4,8 (token actif), 12,4 → 4,8 (token rare), 8,4 → 5,4 et
14,0 → 6,4 (wallets).

À froid avec 5 ms par lecture bloquante (médiane de 5) : 1 lecteur
1 708 → 1 369 ms ; 3 lecteurs 1 860 → 1 380 ms ; 7 lecteurs 1 589 → 1 361 ms
(wallet rare 578 → 391 ms, token rare 371 → 271 ms). À chaud : pas d'écart
mesurable (temps CPU du thread lecteur dans le bruit, ±15 ms sur 1 s).
Limite du simulateur : il ne borne pas le parallélisme du disque, ce qui
avantage l'ancien code (jusqu'à 16+ lectures en vol).
