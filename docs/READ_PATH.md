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
| `TOKEN_HISTORY_READ_AHEAD_HOURS` | 4 | Heures lues en avance au plus, par lecture. |
| `TOKEN_HISTORY_READ_AHEAD_MB` | 8 | Octets en avance de l'heure rendue au plus, par lecture (Mo). |
| `TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB` | 128 | Octets indiqués et pas encore lus au plus, pour tout le processus (Kio). |
| `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` | 100 | Débit du disque supposé (Mo/s), quand la fin d'une indication ne peut pas se voir. |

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
- Les indications de lecture anticipée (`posix_fadvise(WILLNEED)`) ne
  prennent aucune place de lecture : un seul thread d'indications les envoie,
  par pas de 128 Kio (un appel), et seulement quand aucune lecture n'attend
  dans la file (voir « Limite des indications » plus bas).
- Sandbox : le groupe de threads démarre après seccomp ; la liste blanche
  n'a pas changé (`clone` avec `CLONE_THREAD` y était déjà).
  `funrun-sandbox --probe` vérifie que la file lit et envoie une indication
  sous isolation (`read_queue: ok`).
- Les lectures réelles gardent l'indication d'avant la file : un seul
  `posix_fadvise(WILLNEED)` par lecture manquante (Linux en lit une fenêtre
  de lecture anticipée ; la lecture bloquante qui suit lit le reste).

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

- Démarre quand un appelant a lu deux heures de suite de la même lecture
  (portée, fenêtre et options ; `after_hour` = heure précédente) ; une
  lecture d'une heure n'envoie rien. Jamais au-delà de la fin de la fenêtre.
- Suivie par lecture, pas seulement par thread : une fonction qui avance 60
  tokens à la fois (chaque `next()` sur une portée différente) a la lecture
  anticipée de chacun dès sa deuxième heure, sans rien changer à l'ordre de
  ses lectures ni de ses promesses. Table bornée : 256 lectures par thread,
  1 024 pour le processus (quelques centaines d'octets chacune), la moins
  récemment lue retirée d'abord ; au-delà de 256 portées en alternance sur
  un thread, pas de lecture anticipée (comme sans elle). Les lectures se
  partagent la limite des indications à tour de rôle.
- Token : les blocs (et signatures) des heures suivantes.
- Wallet : la fin de `wallets.t2`, puis, à l'appel suivant, le morceau de
  répertoire du wallet, trouvé dans la fin déjà en cache (aucune lecture
  disque, aucun décodage). Les frames de la copie d'un wallet actif ne sont
  connues qu'après décodage : pas lues en avance.
- Seulement des `posix_fadvise(WILLNEED)` envoyés par le thread
  d'indications : rien n'est décodé en avance ni compté dans `read_ms` à part
  le choix (sur le thread appelant : la liste des plages, quelques µs).
- Une heure plus grosse que `TOKEN_HISTORY_READ_AHEAD_MB` à elle seule (la
  suivante) : ses premiers octets seulement.

### Limite des indications (tout le processus)

Le noyau lit une indication après le retour de l'appel, et le disque (file
`none`) sert d'abord ce qui est déjà en file : une indication de 32 Mo
retardait de 15 ms une lecture de 4 Kio sans rapport (même sur NVMe). Les
indications sont donc bornées là où elles coûtent, au disque :

- Un seul thread d'indications (démarré à la première), pas de 128 Kio, à
  tour de rôle entre appelants puis entre les lectures (portées) d'un
  appelant : la première portée ne prend pas tout.
- Aucun pas ne part tant qu'une lecture attend dans la file.
- Octets indiqués et pas encore lus, pour tout le processus :
  `TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB` (128 Kio, un pas) au plus ; un pas
  part toujours si rien n'est en vol.
- Le noyau ne dit pas quand une indication est lue. Un pas compte « en vol »
  jusqu'au premier de :
  1. l'appelant a lu son heure (sa lecture l'a trouvé en cache, ou l'a
     attendu) ;
  2. la dernière page du pas est en cache et lue (`preadv2(RWF_NOWAIT)`
     d'un octet, regardé toutes les 0,5 ms par le thread d'indications) :
     un disque lent ou chargé par d'autres processus garde le pas en vol ;
  3. si le système de fichiers ne peut pas le dire (pas de `RWF_NOWAIT`), ou
     pour un pas dont les pages ne sont pas connues (wallet), le temps que
     `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` met à le lire ;
  4. 250 ms dans tous les cas (pages lues puis aussitôt évincées).
- En attente : 16 par portée, 256 par appelant, 1 024 en tout ; au-delà,
  refusé (renvoyé à l'appel suivant, ou jamais). Une lecture terminée ou
  abandonnée retire ses indications en attente.

Ce qu'une lecture sans rapport attend en plus à cause des indications est
donc borné par ce que le disque met à lire 128 Kio (≈ 0,07 ms ici, ≈ 0,65 ms
à 200 Mo/s), quel que soit le nombre de lectures anticipées.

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
