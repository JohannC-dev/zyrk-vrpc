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
| `TOKEN_HISTORY_READ_DEPTH` | 8 | Lectures bloquantes en vol au plus, et threads d’E/S démarrés au plus, pour tout le processus (1 à 64). |
| `TOKEN_HISTORY_WINDOW_PLAN` | on | `off` : chaque heure est planifiée par ses propres requêtes SQLite, comme avant. |
| `TOKEN_HISTORY_INDEX_PREFETCH` | on | `off` : pas de préchargement des pages du B-tree `blocks` (n'agit qu'avec le plan de fenêtre). |
| `TOKEN_HISTORY_READ_AHEAD` | on | `off` : pas de lecture anticipée des heures suivantes. |
| `TOKEN_HISTORY_READ_AHEAD_HOURS` | 4 | Heures lues en avance au plus, par lecture. |
| `TOKEN_HISTORY_READ_AHEAD_MB` | 8 | Octets en avance de l'heure rendue au plus, par lecture (Mo). |
| `TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB` | 128 | Octets indiqués et pas encore lus au plus, pour tout le processus (Kio). |
| `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` | 100 | Débit du disque supposé (Mo/s), quand la fin d'une indication ne peut pas se voir. |

Les mêmes réglages existent en code : `ColumnsReader::with_options(ReadOptions { .. })`.

## 1. Une file de lecture par processus (`src/read_queue.rs`)

- Les lectures de `token_history::pread` (blocs, signatures, `addrs.bin`,
  `wallets.t2`, pages du B-tree lues en avance) qui manquent au cache (après
  `preadv2(RWF_NOWAIT)` sur le thread appelant, inchangé : une lecture chaude
  ne touche aucun thread) passent par une seule file et une seule limite de
  lectures en vol pour tout le processus.
- Ce que la limite ne couvre pas : les lectures de pages d'`index.sqlite`
  faites par SQLite lui-même, et les `read_exact_at` directs de
  `thp2.rs`/`serve` (blocs bruts, signatures, adresses une à une, côté
  token-api). Elles restent faites par l'appelant, comme avant.
- Les threads d'E/S démarrent à la demande : le premier à la première lecture
  à froid, les suivants seulement quand des lectures attendent sans thread
  libre, `TOKEN_HISTORY_READ_DEPTH` au plus ; plus un thread d'indications,
  à la première indication. Au pire 8 + 1 threads par processus (65 avec
  `TOKEN_HISTORY_READ_DEPTH=64`) ; aucun pour un processus qui ne lit rien à
  froid.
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

- La transaction du plan ne lit que ce qu'elle lisait avant la branche
  (heures, couverture, postings, état des tables ; l'id de la clé et les
  trous de collecte de la fenêtre sont gardés en cache). Puis, hors de toute
  transaction, les pages du B-tree `blocks` que la recherche visitera sont
  lues en parallèle (simple indication : SQLite les relit lui-même) ; puis
  une courte transaction à part lit, pour les heures à venir, leurs lignes
  `hours` (une requête) et, pour un token, l'emplacement de ses blocs (une
  requête groupée `json_each`, pages déjà en cache), seulement si
  `PRAGMA data_version` n'a pas changé depuis le plan (sinon : le chemin par
  heure). Une transaction de lecture longue retarderait le commit du
  collecteur (`journal_mode=DELETE`), et derrière lui les autres lecteurs.
- Le plan est gardé dans la connexion du pool tant que `PRAGMA data_version`
  ne change pas ; revérifié après l'ouverture des fichiers de l'heure. Tout
  autre cas repasse par l'ancien chemin par heure.
- Les heures d'un token sont planifiées par tranches qui doublent (1, 2, 4…
  heures) : une lecture d'une heure n'en planifie qu'une. 65 536 blocs par
  plan au plus ; un plan coupé par cette limite est gardé jusqu'à ce que la
  lecture le dépasse (pas de nouveau plan à chaque heure).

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

### token-api et history2

Les threads HTTP de token-api partagent maintenant une seule profondeur de 8
(avant la file : 8 par lot, donc jusqu'à 8 × 8 en vol). Mesuré à froid, 8
threads « HTTP » sur le store de 24 h, simulateur à 5 ms (médiane de 3) :
première page de 80 portées 3 569 ms (`main`) → 3 575 ms ; toutes les pages
de 16 portées sur 4 h 25,6 s → 25,9 s, autant que la file coupée (25,9 s) :
pas d'écart mesurable, les lots de token-api dépassent rarement 8 lectures.
La file reste donc active par défaut pour tous les binaires ;
`TOKEN_HISTORY_READ_QUEUE=off` redonne exactement l'ancien comportement par
lot. history2 n'a pas été mesuré à part (ses lectures passent par les mêmes
fonctions).

## Mesures (store réel de 24 h, `research/slowdisk`)

`research/slowdisk/slowdisk.c` (LD_PRELOAD, mesure seulement) compte les
lectures qui manquent au cache (SQLite compris) et peut ajouter un délai à
chacune ; `research/slowdisk/bench.sh` lance 1, 3 et 7 lecteurs simultanés.

Lectures bloquantes faites une à la fois, et temps total, à froid, 5 ms par
lecture bloquante (médiane de 5 ; `main` → première version de la branche →
version actuelle, lecture anticipée bornée) :

| Lecteurs | une à la fois | temps total (ms) |
|---|---|---|
| 1 | 128 → 66 → 66 | 1 856 → 1 362 → 1 370 |
| 3 | 132 → 75 → 76 | 1 701 → 1 400 → 1 382 |
| 7 | 77 → 66 → 65 | 1 594 → 1 382 → 1 371 |

À 7 lecteurs, les portées rares gagnent un peu moins qu'avec la première
version (wallet rare 593 → 386 → 433 ms, token rare 388 → 275 → 296 ms) :
c'est le prix de la limite des indications, toujours plus rapide que `main`.

Un seul thread qui avance toutes les portées à tour de rôle (`CYCLE=1`,
24 h, 2 ms par lecture bloquante, médiane de 3, première version → actuelle) :
60 tokens 26,8 → 16,6 s (lectures une à la fois 3 288 → 2 018), 20 wallets
1,79 → 1,66 s (292 → 231).

Une lecture de 4 Kio sans rapport, à froid, pendant la lecture anticipée
(`examples/hint_impact.rs` et un banc direct de la file ; NVMe de cette
machine, pire lecture d'un tour, médiane de 12 tours) : au repos 0,24 ms ;
motif de 4 h × 8 Mo de la première version 15,8 ms (×66), 2 Mo par heure
4,3 ms ; version actuelle, même demande 0,37 à 0,48 ms (×1,5 à 2).

Transaction de lecture la plus longue d'un lecteur, index froid (médiane
de 5, `main` → première version → actuelle) : token actif 25,8 (bruité) →
4,28 → 4,07 ms, token rare 1,47 → 1,80 → 1,40 ms, wallets 0,46 → 0,51 →
0,44 ms et 0,53 → 0,64 → 0,53 ms.

À chaud, temps CPU du thread lecteur (médiane de 7) : token actif 1 041 →
1 055 → 1 030 ms, wallet actif 749 → 766 → 735 ms, token rare 23,1 → 22,9 →
22,5 ms. Les empreintes SHA-256 des lots sont identiques partout.
Limite du simulateur : il ne borne pas le parallélisme du disque, ce qui
avantage l'ancien code (jusqu'à 16+ lectures en vol).
