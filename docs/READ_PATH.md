# Chemin de lecture à froid : file de lecture, plan de fenêtre, lecture anticipée

Trois optimisations du chemin `ColumnsReader::read_hour` (funrun) et de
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
