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
  Pied de 88 octets (version 3) : magie `THWD`, version, identifiant du
  store, époque (voir plus bas), empreinte SHA-256 des tables. Environ
  0,8 Mo par jour (631 443 wallets sur un jour réel), dont 4 Ko de tables.
  Un index d'une autre version (1, 2) est ignoré et refait par la
  maintenance ; un lecteur plus ancien ignore un index de version 3.
- Lecture, sans jamais attendre le disque : l'index ne sert pour une heure
  que si ce qu'il faut (les métadonnées du fichier, ses tables, le morceau
  du wallet) est déjà dans le cache de pages, lu par `preadv2(RWF_NOWAIT)`.
  Ce qui manque est demandé en avance (`posix_fadvise(WILLNEED)`, par les
  threads d'E/S de la file de lecture, qui ouvrent aussi le fichier) et
  l'heure passe par le chemin par heure en attendant. Dès que le wallet est
  connu, tous les jours de la fenêtre (32 au plus) sont demandés d'un coup :
  le fichier et sa fin quand ses tables ne sont pas connues, le morceau du
  wallet quand elles le sont (deuxième wallet sur une connexion chaude).
  Après une heure ou deux de lecture, l'index est en cache et les heures
  absentes sont sautées. Résultat : l'index ne coûte jamais une lecture
  bloquante, il ne fait qu'en éviter.
- Gardé par connexion : les tables de chaque jour et le masque du dernier
  wallet. Aucun fichier ne reste ouvert (un seul à la fois, le temps d'une
  lecture en cache : le sandbox limite à 256 descripteurs) ; avant de
  répondre pour une heure d'un jour, l'appel revérifie le fichier de ce
  jour (`statx` : appareil, inode, taille, date).
- Une heure est sautée, sans être ouverte, seulement si l'index couvre cette
  heure à sa révision actuelle (la ligne `hours` du plan) et que le wallet n'y
  a pas d'entrée. Elle rend alors exactement ce que rend la recherche dans
  `wallets.t2` pour un wallet absent : un lot vide (même lot vide incomplet
  sur un trou de collecte, même `after_hour`, `resume_after`, compteurs).
- Tout autre cas repasse par le chemin par heure, pour l'heure ou pour le
  jour, sans erreur : pas d'index, autre version, autre store, fichier
  tronqué ou abîmé, heure non couverte, réparée, rescellée ou retirée depuis,
  octets pas encore en cache, erreur de lecture, autre époque.
- Changement de comportement (voulu) : un `wallets.t2` abîmé d'une heure
  sautée grâce à l'index n'est plus signalé : la lecture réussit, avec un
  résultat juste (le wallet n'a pas d'entrée dans cette heure). Sans index,
  ou avec l'index coupé, la même lecture échoue comme avant.
- Lecture anticipée : les heures où l'index (déjà chargé) dit le wallet
  absent ne sont plus indiquées ; les 4 heures lues en avance sont celles où
  il est présent.
- Ids : ceux de `wallets.t2` (positions dans `addrs.bin`, qui ne fait que
  grandir ; l'élagage ne retire que les clés de mints et de pools). L'index
  répond pour un id ce que répondent les répertoires dont il est tiré.
- Identifiant du store : les ids n'ont de sens que dans un store. Un store
  refait depuis les mêmes archives a les mêmes révisions d'heures mais
  d'autres ids : un dossier `days/` resté à côté répondrait faux. Chaque
  store a donc un identifiant aléatoire (ligne `store_id` de la table
  `meta`, 16 octets, créé avec le store ; un store plus ancien en reçoit un
  à la prochaine ouverture en écriture, c'est-à-dire au redémarrage du
  collecteur, ou par `build-wallet-days`). L'index l'enregistre ; un index
  d'un autre identifiant, ou sans identifiant (version 1), est ignoré et
  refait. Une copie du store garde son identifiant (ses ids aussi). Limite :
  deux copies d'un même store qui collectent ensuite chacune de leur côté
  gardent le même identifiant ; copier un `days/` de l'une vers l'autre
  n'est pas détecté.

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
- Écriture : l'époque du store est lue d'abord (avant les lignes et les
  fichiers) et inscrite dans l'index ; fichier temporaire, `fsync` ; puis,
  verrou pris (`days/wallets.lock`, `flock` exclusif), dernière vérification
  que chaque `wallets.t2` lu est toujours le même fichier (appareil, inode,
  taille, mtime et ctime à la nanoseconde ; la fin du fichier, les lignes
  `hours` et l'époque sont revérifiées juste avant, hors verrou), renommage,
  verrou rendu, puis `fsync` du dossier. Le verrou n'est tenu que pour ces
  `statx` et le renommage, jamais pendant les lectures, la compression ou
  les `fsync`.
- Priorité : le fil du collecteur tourne à nice 19 et en classe d'E/S
  « idle ». Il ne tient jamais le verrou à cette priorité : l'étape sous
  verrou passe par un fil « publieur » lancé avant la baisse de priorité
  (un fil non privilégié ne peut pas remonter sa priorité), donc à la
  priorité du collecteur. Mesure (`lock_wait_under_cpu_load`, 12 fils
  occupés sur 12 cœurs, 30 s par mode, ~28 000 prises du verrou par un
  écrivain) : étape sous verrou sur le fil abaissé, médiane 4 µs, p99
  13 µs, max 62 ms ; sur le publieur, médiane 5 µs, p99 13 µs, max 87 µs.
  Borne : un scellement attend le verrou au plus le temps de 24 `statx` et
  d'un renommage à priorité normale (moins d'une milliseconde mesurée, plus
  si les inodes sont à relire sur un disque saturé).
- Coût mesuré : 1,7 s de CPU et ~167 Mo lus par jour (les 24 répertoires).
- Propriétaire : `days/` et tout ce qu'il contient doivent appartenir à
  l'utilisateur du collecteur (dans le conteneur : `app`, uid 10001, voir
  `Dockerfile`), sinon il ne peut plus retirer un index (voir « époque »).
  `build-wallet-days` vérifie l'utilisateur : celui à qui appartient
  `index.sqlite`, ou root (ce qu'il crée sous `days/` est alors donné à ce
  propriétaire, avec un avertissement) ; tout autre utilisateur est refusé.
  Dans le conteneur : `docker exec <conteneur> history2 build-wallet-days
  …`, sans `-u`. Le verrou s'ouvre en lecture seule quand il existe
  (`flock` n'exige pas le droit d'écrire).

Jamais d'index périmé visible, même un instant : tout écrivain qui remplace
ou retire le `wallets.t2` d'une heure publiée retire l'index du jour sous le
même verrou, une fois ses nouveaux fichiers en place (ou avant de publier la
ligne `hours`). Donc soit la dernière vérification du constructeur voit les
nouveaux fichiers (rien n'est publié), soit l'écrivain retire l'index publié
juste avant. Les lecteurs ne prennent jamais ce verrou (aucun appel système
nouveau pour eux). Un constructeur arrêté net rend le verrou (le noyau le
libère) ; son fichier temporaire est balayé après une heure ; deux
constructeurs du même jour publient chacun un index vérifié.

Quand l'index ne peut pas être retiré (droits, montage en lecture seule,
erreur d'E/S, verrou impossible à prendre) : l'époque du store. C'est un
compteur (ligne `wallet_days_epoch` de la table `meta`, 0 sans ligne) que
chaque index inscrit. Un lecteur ne se sert d'un index que si son époque
est celle du store au moment de répondre : il la relit chaque fois que
`PRAGMA data_version` a changé (un autre écrivain a validé), donc elle est
au moins aussi récente que la ligne `hours` qu'il vient de lire. Un
écrivain qui n'a pas pu retirer l'index écrit l'erreur (chemin, cause et
remède) et augmente l'époque dans la transaction même qui publie sa ligne
`hours` (ou la retire). Pourquoi un index périmé ne peut plus être cru :

- un lecteur qui voit la nouvelle ligne voit aussi la nouvelle époque
  (même validation) ; tous les index plus anciens sont ignorés, sans
  toucher à leurs fichiers ni avoir le droit d'y écrire ;
- un index de la nouvelle époque a été construit par un constructeur qui a
  lu l'époque après cette validation, donc après la mise en place des
  fichiers de l'écrivain (posés avant la validation) : il décrit les
  nouveaux fichiers ;
- un constructeur qui a lu l'ancienne époque inscrit l'ancienne : ignoré.

Le scellement ne reste donc jamais bloqué par cet index facultatif ; le
prix est que tous les jours sont refaits par la maintenance (1,7 s de CPU
chacun, un par moment de calme), et que le jour dont le dossier reste
interdit en écriture ne peut pas être refait (erreur notée, nouvel essai
toutes les 10 min) : ses lectures prennent le chemin par heure, avec le
même résultat. Remède : rendre `days/` au propriétaire du store
(`chown -R`). Le cas normal (fichier retiré) ne change pas l'époque :
l'augmenter à chaque scellement ferait refaire tous les jours chaque heure.
Le verrou reste donc utile : il ordonne la dernière vérification et le
renommage du constructeur avec la suppression faite par les écrivains.

Cycle de vie, écrivain par écrivain (ordre des étapes) :

| Écrivain | Ordre | Si l'index ne peut pas être retiré |
|---|---|---|
| scellement (`append_hour`, collecteur, archive, réparation) | fichiers de l'heure ; index retiré (verrou) ; transaction : ligne `hours` et blocs, validée | époque augmentée dans cette transaction (erreur notée) |
| `remove-hours` (et réparation depuis l'archive) | transaction : lignes retirées, index retiré (verrou) avant la validation ; index retiré encore ; dossier retiré | époque augmentée dans la transaction ; le rescellement la ré-augmente si besoin |
| `build-wallet-files`, `upgrade-hours` sans découpe (`build_from_blocks`) | verrou (`days/` créé s'il manque : l'étape est toujours sous verrou) ; index retiré ; `wallets.t2` renommé ; verrou rendu | erreur avant le renommage : rien ne change, l'heure garde son fichier |
| constructeur | époque, lignes, fichiers lus ; index écrit, `fsync` ; vérifications hors verrou ; verrou ; identité des fichiers ; renommage ; verrou rendu | (lui-même : échec d'écriture, erreur notée) |
| `upgrade-hours` avec découpe | blocs, nombre de blocs, puis `wallets.t2` | non retiré : la révision change (plus de blocs), l'index ne sert plus pour l'heure ; la maintenance le refait |
| recompression | blocs et `wallets.t2` recompressés | gardé : mêmes révisions, même répertoire |
| rétention (`prune_days`) | lignes, puis dossiers des heures, puis `days/<jour>` | parti avec le jour (heures déjà absentes) |
| `drop-sigs`, `tx.t2`, `order.t2`, `tokens.t2` | fichiers que l'index ne décrit pas | gardé |

### Mesures de l'index par jour

Répartition (`examples/wallet_day_stats.rs`, 24 h réelles, 631 443 wallets) :
heures où un wallet a des entrées, sur 24.

| Wallets | 1 h | 2-3 h | 4-8 h | 9-23 h | 24 h | moyenne |
|---|---|---|---|---|---|---|
| tous | 43,2 % | 24,3 % | 13,9 % | 16,4 % | 2,2 % | 4,9 h |
| ≥ 10 entrées (222 095) | 5,5 % | 16,4 % | 25,7 % | 46,2 % | 6,2 % | 10,8 h |
| ≥ 100 entrées (24 087) | 0,7 % | 4,3 % | 17,7 % | 57,4 % | 19,9 % | 15,8 h |
| ≥ 1 000 entrées (2 303) | 0,2 % | 1,2 % | 9,1 % | 41,0 % | 48,5 % | 19,6 h |

Les trois wallets du banc (FFWM…, haqq…, ARu4…) ont des entrées dans les
24 heures : l'index ne leur évite rien.

Lectures bloquantes à froid faites une à la fois, et temps avec 5 ms par
lecture bloquante (`research/slowdisk`, sans signatures, médianes de 5,
index coupé (`TOKEN_HISTORY_WALLET_DAYS=off`) puis actif, même binaire ;
résultats identiques octet pour octet, même empreinte SHA-256). « 1er » :
premier wallet d'une connexion ; « 2e » : un autre wallet lu ensuite sur la
même connexion (le premier est EgSK…, ou FFWM… pour EgSK…), ses lectures
comptées à part. L'index lui-même : 0 lecture bloquante dans tous les cas.

| Wallet (heures/jour) | 24 h réelles, 1er | 24 h, 2e | 7 jours, 1er | 7 jours, 2e |
|---|---|---|---|---|
| 5TZm… (1) | 52 → 14 ; 254 → 58 ms | 24 → 6 ; 125 → 32 ms | 313 → 25 ; 1 602 → 118 ms | 150 → 14 ; 787 → 84 ms |
| B5Hq… (1) | 59 → 16 ; 294 → 74 ms | 29 → 7 ; 157 → 43 ms | 348 → 40 ; 1 814 → 230 ms | 185 → 22 ; 1 008 → 166 ms |
| 14FG… (2) | 60 → 20 ; 311 → 105 ms | 31 → 10 ; 177 → 70 ms | 336 → 48 ; 1 834 → 351 ms | 193 → 30 ; 1 133 → 283 ms |
| x1zu… (3) | 59 → 26 ; 299 → 129 ms | 34 → 15 ; 185 → 87 ms | 359 → 70 ; 1 899 → 415 ms | 203 → 51 ; 1 123 → 337 ms |
| 28xj… (6) | 59 → 32 ; 301 → 160 ms | 37 → 18 ; 203 → 105 ms | 334 → 107 ; 1 776 → 608 ms | 241 → 82 ; 1 331 → 505 ms |
| CxGA… (7) | 63 → 36 ; 357 → 221 ms | 40 → 25 ; 250 → 174 ms | 340 → 116 ; 2 035 → 889 ms | 221 → 92 ; 1 492 → 824 ms |
| 6fsi… (18) | 72 → 68 ; 396 → 378 ms | 59 → 57 ; 345 → 333 ms | 318 → 285 ; 1 932 → 1 716 ms | 257 → 229 ; 1 629 → 1 448 ms |
| FFWM… (24) | 62 → 61 ; 425 → 409 ms | 52 → 52 ; 387 → 395 ms | 190 → 189 ; 1 871 → 1 823 ms | 246 → 246 ; 2 230 → 2 234 ms |
| EgSK… (24) | 88 → 87 ; 469 → 465 ms | 60 → 60 ; 338 → 343 ms | 378 → 376 ; 2 187 → 2 185 ms | 199 → 199 ; 1 284 → 1 253 ms |

Aucune forme de wallet ne fait plus de lectures bloquantes avec l'index ;
les temps des wallets de 24 heures sont dans le bruit (machine chargée ;
FFWM… et EgSK… sur 7 jours : 6 essais, ordre coupé/actif alterné).

Prix de la règle « ne jamais attendre l'index » : les premières heures
d'une lecture passent par le chemin par heure le temps que l'index arrive
en cache. Mesuré contre un index déjà en cache (heures froides) : 5TZm…
sur 24 h, 14 → 12 lectures une à la fois, 58 → 48 ms ; sur 7 jours, 25 → 23,
118 → 109 ms ; 14FG… sur 7 jours 48 → 46, 351 → 343 ms. La version qui
attendait l'index mesurait 11 lectures et 46 ms (24 h) et 24 lectures et
124 ms (7 jours) pour 5TZm… : l'essentiel du gain reste.

À chaud (cache plein ; mesuré sur la version précédente, médianes de 9 à
18, temps CPU du thread lecteur ; à chaud la lecture actuelle trouve tout en
cache et sert l'index dès la première heure, comme elle) : pas d'écart
mesurable pour les wallets de 24 heures (haqq… sur 7 jours : 555 ms index
actif, 553 ms index coupé ; FFWM… sur 24 h : 128 ms contre 136 ms coupé) ;
les wallets rares gagnent (5TZm… sur 7 jours : 20 → 12 ms).

« 7 jours » : un store synthétique (7 jours complets faits de copies
reflink des 24 heures réelles, chaque heure HH copie de l'heure réelle HH),
lu sur une fenêtre qui garde les lignes (horodatées au 6-7 novembre). Il
mesure les lectures et leur enchaînement sur plusieurs jours ; il ne
montre pas un wallet absent de jours entiers (chaque jour y est le même),
cas où le gain est plus grand encore. Sur 24 h réelles, l'index est
partiel (8 + 16 heures, `--partial`) : aucun jour UTC complet dans le store.

Sandbox : Landlock autorise déjà la lecture de tout le dossier THP2 (donc
`days/`) ; aucun appel système nouveau (`openat`, `statx`,
`preadv2(RWF_NOWAIT)`, `fadvise(WILLNEED)` déjà permis ; l'époque est lue
par SQLite, comme le reste de `meta`). Le verrou (`flock`) n'est pris que
par le collecteur et la ligne de commande, hors sandbox.

Coût de l'époque pour un lecteur : un `PRAGMA data_version` par heure
(sans E/S), et une requête sur `meta` après chaque validation d'un autre
écrivain (page déjà lue pour l'identifiant du store, en général en cache).

Avec `TOKEN_HISTORY_READ_QUEUE=off`, il n'y a pas de threads d'E/S : les
sondes des index (ouverture du fichier, `fstat`, indication de lecture
anticipée) tournent sur le thread qui lit, de même que le `statx` du jour
courant. Les octets de l'index ne sont toujours jamais attendus, mais ces
appels peuvent attendre des métadonnées froides : au plus ~3 lectures par
jour de la fenêtre (le dossier `days/<jour>/`, l'inode du fichier), contre
au moins 48 par jour pour le chemin par heure (fin de `wallets.t2` et
morceau de répertoire, pour chacune des 24 heures). Estimation, non
mesurée.

Indications : tout ce que `days.rs` envoie à la file de lecture passe par
une seule fonction, `hint_day` (une tâche par jour, marquée de l'heure lue
et du nombre d'octets indiqués).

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
