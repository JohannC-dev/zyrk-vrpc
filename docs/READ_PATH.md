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
| `TOKEN_HISTORY_READ_DEPTH` | 8 | Lectures bloquantes en vol au plus, et threads d’E/S démarrés au plus, pour tout le processus (1 à 64). |
| `TOKEN_HISTORY_WINDOW_PLAN` | on | `off` : chaque heure est planifiée par ses propres requêtes SQLite, comme avant. |
| `TOKEN_HISTORY_INDEX_PREFETCH` | on | `off` : pas de préchargement des pages du B-tree `blocks` (n'agit qu'avec le plan de fenêtre). |
| `TOKEN_HISTORY_READ_AHEAD` | on | `off` : pas de lecture anticipée des heures suivantes. |
| `TOKEN_HISTORY_READ_AHEAD_HOURS` | 4 | Heures lues en avance au plus, par lecture. |
| `TOKEN_HISTORY_READ_AHEAD_MB` | 8 | Octets en avance de l'heure rendue au plus, par lecture (Mo). |
| `TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB` | 128 | Octets indiqués et pas encore lus au plus, pour tout le processus (Kio). |
| `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` | 100 | Débit du disque supposé (Mo/s), quand la fin d'une indication ne peut pas se voir. |
| `TOKEN_HISTORY_WALLET_DAYS` | on | `off` : un wallet ouvre chaque heure de la fenêtre, comme avant (l'index par jour n'est pas lu). |
| `TOKEN_HISTORY_BUILD_WALLET_DAYS` | on | Collecteur (`history2 materialize`) : `off` : il ne construit plus les index par jour (ceux déjà là restent lus tant qu'ils sont à jour). |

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
     d'un octet, regardé par le thread d'indications 0,5 ms après le pas
     quand un autre pas l'attend, puis deux fois plus tard à chaque fois,
     2 ms d'écart au plus) : un disque lent ou chargé par d'autres processus
     garde le pas en vol ;
  3. si le système de fichiers ne peut pas le dire (pas de `RWF_NOWAIT`), ou
     pour un pas dont les pages ne sont pas connues (wallet), le temps que
     `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` met à le lire ;
  4. 250 ms dans tous les cas (pages lues puis aussitôt évincées).
- Au plus 6 pas en vol gardent leur fichier ouvert (pour regarder leur
  dernière page) ; aucun pas ne part tant que 6 le gardent.
- En attente : 16 par portée, 256 par appelant, 1 024 en tout. Quand les
  1 024 sont pris, une indication d'un appelant qui en a moins que sa part
  (1 024 / appelants qui en ont) prend la place de la plus récente de
  l'appelant qui en a le plus ; sinon refusée (renvoyée à l'appel suivant,
  ou jamais). Quatre exécutions ne gardent donc plus toutes les places.
- Une lecture terminée, remplacée ou retirée de la table des lectures
  suivies retire ses indications en attente. Une lecture abandonnée en
  cours de fenêtre (le guest s'arrête de lire) les garde jusqu'à ce qu'elle
  sorte de la table, ou au plus 10 s sans nouvelle lecture ni nouvelle
  indication de sa part : elles sont alors retirées.
- Le thread d'indications ne se réveille pas pour rien : sans pas en vol,
  il dort jusqu'à ce qu'on le réveille (indication ajoutée ou lue, ou la
  dernière lecture en file prise par un thread d'E/S) ; avec un pas en vol,
  il regarde selon le recul ci-dessus ; sinon il dort jusqu'à la fin du
  temps d'un pas en vol.

Ce qu'une lecture sans rapport attend en plus à cause des indications d'un
processus est donc borné par ce que le disque met à lire 128 Kio
(≈ 0,07 ms ici, ≈ 0,65 ms à 200 Mo/s), quel que soit le nombre de lectures
anticipées de ce processus. La borne est par processus, pas pour la
machine : chaque sandbox (un processus par compte) a la sienne. Au pire,
16 sandboxes qui lisent en avance en même temps gardent 16 × 128 Kio = 2 Mio
d'indications en file au disque ; une lecture sans rapport peut alors
attendre ce que le disque met à lire 2 Mio, comme mesuré plus bas pour un
motif de 2 Mo (4,3 ms ici, au lieu de 0,24 ms au repos ; ≈ 10 ms à
200 Mo/s). La première version, sans limite, envoyait jusqu’à 32 Mo par lecture.

### Descripteurs de fichiers (sandbox : 256 au plus par processus)

Une indication en attente ne garde aucun descripteur : elle garde le chemin.
Chaque pas ouvre le fichier, vérifie que c'est encore celui de son premier
pas (sinon, fichier supprimé ou remplacé par un renommage : l'indication est
abandonnée sans bruit), envoie l'indication, puis le ferme, ou le garde
tant que le pas est en vol (6 au plus). Une indication « une fois »
(`HintWork::Once`, wallet) ouvre ses fichiers pendant son exécution, 2 à la
fois au plus, et les ferme avant de rendre la main. Le thread d'indications
tient donc 8 descripteurs au plus (`read_queue::HINT_FILES`), quel que soit
le nombre d'indications en attente (avant : un par portée en attente d'une
indication de plus de 128 Kio, jusqu'à 1 024, donc des `EMFILE` dans le
sandbox).

Pire cas du chemin de lecture, par processus sandbox, avec W exécutions qui
lisent en même temps (W = `--workers`, 8 par défaut) :

| Qui | Gardés entre deux appels | Pendant un appel |
|---|---|---|
| Connexion du pool (W au plus : une par lecture simultanée) | `index.sqlite` par SQLite, `addrs.bin`, `index.sqlite` pour le préchargement des pages du B-tree (nouveau), les fichiers de la dernière heure de `thp2::Store` (2) : 5 | + le journal SQLite s'il existe (1) |
| Lecture d'une heure en cours (W au plus) | 0 | blocs, signatures, `wallets.t2`, ordre, transactions : 5 |
| Thread d'indications | 6 | 8 |
| Index des heures ouvertes | 0 (segments `mmap`, descripteur fermé) | 1 |

Soit au plus W × 11 + 9 = 97 pour W = 8 (`main` : W × 10 + 1 = 81), sous les
256 du sandbox ; le reste est au guest et au processus (socket, stdio).
Le plan de fenêtre et les caches de clés et de trous ne gardent aucun
fichier. Vérifié : `crates/history-columns/tests/descriptors.rs` (le vrai
lecteur, beaucoup de portées lues à tour de rôle à froid, sous
`RLIMIT_NOFILE` = 64 : aucune lecture ne manque, au plus 11 fichiers du
store ouverts pour 2 appelants) et les tests de `src/read_queue.rs`.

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
  Ce qui manque est demandé en avance (`posix_fadvise(WILLNEED)`, par le
  thread d'indications de la file de lecture, qui ouvre aussi le fichier ;
  voir « Indications de l'index » plus bas) et l'heure passe par le chemin
  par heure en attendant. Dès que le wallet est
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
erreur d'E/S, verrou impossible à prendre, ou dossier qui ne peut pas être
synchronisé après la suppression : sans `fsync` du dossier, une coupure de
courant ferait revenir le fichier) : l'époque du store. C'est une valeur
aléatoire de 64 bits (ligne `wallet_days_epoch` de la table `meta`, créée
avec le store, ou à la première ouverture en écriture d'un store plus
ancien) que chaque index inscrit. Un lecteur ne se sert d'un index que si
son époque est ÉGALE à celle du store au moment de répondre (aucun ordre
entre époques) : il la relit chaque fois que `PRAGMA data_version` a changé
(un autre écrivain a validé), donc elle est au moins aussi récente que la
ligne `hours` qu'il vient de lire. Sans ligne, ou une valeur illisible :
aucun index n'est cru ni construit. Un écrivain qui n'a pas pu retirer
l'index écrit l'erreur (chemin, cause et remède) et remplace l'époque par
une nouvelle valeur aléatoire (jamais celle qu'elle remplace) dans la
transaction même qui publie sa ligne `hours` (ou la retire). Une valeur
aléatoire ne revient pas par hasard : avec un compteur, un `index.sqlite`
restauré d'une sauvegarde (époque plus basse) remontait, au fil des
suppressions manquées, jusqu'à l'époque d'index restés dans `days/`, qui
redevenaient crus ; de même une ligne retirée à la main (qui valait 0).
Reste une règle d'exploitation : après avoir restauré `index.sqlite` d'une
sauvegarde, supprimer `days/` (un index de l'époque de la sauvegarde a pu
devenir faux depuis ; voir `docs/DEPLOY.md`). Pourquoi un index périmé ne
peut plus être cru :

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
| `build-wallet-files`, `upgrade-hours` sans découpe (`build_from_blocks`) | verrou (`days/` créé s'il manque : l'étape est toujours sous verrou) ; index retiré, dossier du jour synchronisé (seulement s'il y avait un index) ; `wallets.t2` renommé ; verrou rendu | erreur avant le renommage (suppression ou synchronisation) : rien ne change, l'heure garde son fichier |
| constructeur | époque, lignes, fichiers lus ; index écrit, `fsync` ; vérifications hors verrou ; verrou ; identité des fichiers ; renommage ; verrou rendu | (lui-même : échec d'écriture, erreur notée) |
| `upgrade-hours` avec découpe | blocs, nombre de blocs, puis `wallets.t2` | non retiré : la révision change (plus de blocs), l'index ne sert plus pour l'heure ; la maintenance le refait |
| recompression | blocs et `wallets.t2` recompressés | gardé : mêmes révisions, même répertoire |
| rétention (`prune_days`) | lignes, puis dossiers des heures, puis `days/<jour>` | parti avec le jour (heures déjà absentes) |
| `drop-sigs`, `tx.t2`, `order.t2`, `tokens.t2` | fichiers que l'index ne décrit pas (`sig_bytes` n'entre pas dans la révision) | gardé |
| découpe des lignes de tokens (index version 2, `split_step`) | lignes `token_days_v1` → `token_blocks` + `token_curves`, par petites transactions | gardé : aucune heure, aucun `wallets.t2` touché ; chaque lot change `PRAGMA data_version` (coût lecteur plus bas) |
| copie compacte (`drop-wallet-tables`) | toutes les tables gardées copiées, `meta` comprise | gardé : même `store_id`, même époque |

Vérifié sur la branche d'intégration (après la découpe de l'index, la
nouvelle file de lecture et le nouveau décodeur) : tout scellement passe par
`append_hour`, tout retrait par `remove_hours` ou `prune_days`, et l'ordre
ci-dessus y est inchangé ; les seuls écrivains ajoutés (`split_step`,
`split-token-rows`) ne touchent que les lignes de tokens.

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

Coût de l'époque pour un lecteur : aucun `PRAGMA data_version` de plus
avec le plan de fenêtre (celui que la lecture vient de lire après la ligne
de l'heure est réutilisé ; avant : un de plus par heure, ~4,7 µs, ~3,4 ms
pour 30 jours d'un wallet) ; un par heure sans le plan
(`TOKEN_HISTORY_WINDOW_PLAN=off`), lu après la ligne. Et une requête sur
`meta` après chaque validation d'un autre écrivain (page déjà lue pour
l'identifiant du store, en général en cache). Pendant la découpe des lignes
de tokens, chaque lot valide : au plus une requête sur `meta` par heure lue,
le temps de la découpe (le plan de fenêtre, lui, est refait à chaque lot).

Avec `TOKEN_HISTORY_READ_QUEUE=off`, il n'y a pas de threads d'E/S : les
sondes des index (ouverture du fichier, `fstat`, indication de lecture
anticipée) tournent sur le thread qui lit, de même que le `statx` du jour
courant. Les octets de l'index ne sont toujours jamais attendus, mais ces
appels peuvent attendre des métadonnées froides : au plus ~3 lectures par
jour de la fenêtre (le dossier `days/<jour>/`, l'inode du fichier), contre
au moins 48 par jour pour le chemin par heure (fin de `wallets.t2` et
morceau de répertoire, pour chacune des 24 heures). Estimation, non
mesurée.

### Indications de l'index

Tout ce que `days.rs` envoie à la file de lecture passe par une seule
fonction, `hint_day`, et par l'API publique
(`pread::will_need_later(flux, heure, HintWork)`) :

- une tâche par jour, petite et « une fois » : la sonde d'un jour
  (`HintWork::Once` : ouvre le fichier, `fstat`, indication de sa fin
  — 8 Kio au plus —, le ferme ; comptée pour ces 8 Kio) ; la fin ou le
  morceau d'un wallet dont la place est connue (`HintWork::range`, son vrai
  nombre d'octets, 64 Kio au plus pour un morceau) ;
- marquée de l'heure lue ; sur un flux propre à l'appelant (le thread),
  quelles que soient ses connexions et ses fenêtres (pas celui de la
  lecture anticipée du wallet : une heure rendue n'y retire rien) ;
- en attente, aucune ne garde de descripteur (un chemin) ; le thread
  d'indications ouvre au plus un fichier pour une sonde, un pour un pas de
  plage : dans les 8 de `read_queue::HINT_FILES` ;
- comptées dans la limite des octets en vol (128 Kio pour le processus) et
  dans les bornes d'attente : 16 par flux, donc 16 au plus pour l'index,
  des 256 de l'appelant (les 240 autres restent à sa lecture anticipée) et
  des 1 024 du processus ;
- refusée (bornes atteintes, ou pas de thread d'indications) : rien n'est
  noté, le jour passe par le chemin par heure, et l'appel suivant la
  redemande ; jamais d'erreur. Une sonde abandonnée par la file sans avoir
  tourné (lecture finie, trop vieille, cédée à un autre appelant) le dit
  (elle marque le jour) : elle est redemandée à l'appel suivant, sans
  attendre les 5 s d'une sonde perdue.

Une fenêtre de 31 jours demande 31 sondes au premier appel : 16 sont
prises, 15 refusées et redemandées aux appels suivants (mesures plus bas).

Descripteurs (tableau de la section 3) : le thread qui lit ouvre au plus un
index à la fois, le temps d'une lecture en cache, et le ferme avant
d'ouvrir les fichiers de l'heure : le pire cas par lecture (5) ne change
pas ; le thread d'indications reste à 8 au plus. Total inchangé :
W × 11 + 9 = 97 pour W = 8.

### Mesures après l'intégration (nouvelle file, nouveau décodeur, index version 2)

Même binaire, index coupé (`TOKEN_HISTORY_WALLET_DAYS=off`) puis actif,
ordre alterné d'un essai à l'autre, à froid (store évincé), 5 ms par
lecture bloquante (`research/slowdisk`), sans signatures, médianes ; copie
reflink du store de 24 h, index version 1 découpé d'abord
(`history2 split-token-rows` : 292 lots, 90 s, comme le fera le collecteur),
puis index par jour `--partial` (8 + 16 heures). Empreintes SHA-256
identiques partout. Machine chargée par d'autres processus.

| Wallet (heures/jour) | 1er wallet : lectures bloquantes ; ms | 2e wallet : ms |
|---|---|---|
| 5TZm… (1) | 54 → 16 ; 258 → 59 | 125 → 32 |
| B5Hq… (1) | 68 → 23 ; 295 → 68 | 148 → 35 |
| 14FG… (2) | 81 → 40 ; 305 → 98 | 171 → 63 |
| x1zu… (3) | 76 → 42 ; 303 → 126 | 184 → 83 |
| 28xj… (6) | 62 → 34 ; 303 → 155 | 185 → 87 |
| CxGA… (7) | 114 → 88 ; 347 → 205 | 222 → 139 |
| 6fsi… (18) | 98 → 94 ; 386 → 365 | 301 → 292 |
| HrXw… (22) | 202 → 199 ; 457 → 425 | 394 → 379 |
| EgSK… (24) | 190 → 189 ; 463 → 453 | 328 → 327 |
| 2k2G… (24) | 79 → 77 ; 327 → 317 | 260 → 256 |

5 essais par mode, 11 pour 6fsi…, EgSK… et 2k2G… ; « 2e wallet » : lu
après FFWM… sur la même connexion (`SEQ=1`). Aucune forme de wallet n'est
plus lente ni ne fait plus de lectures bloquantes avec l'index.

Fenêtre de 31 jours (la plus longue permise), store synthétique de 31 jours
complets (2026-10-06 au 2026-11-05, chaque heure HH copie reflink de
l'heure réelle HH, 31 index complets, 41 s de CPU pour les construire) ;
mêmes conditions, 3 essais (8 pour 18 et 24 h) :

| Wallet (heures/jour) | lectures bloquantes | ms | indications de l'index : envoyées / refusées |
|---|---|---|---|
| 5TZm… (1) | 1 279 → 50 | 6 771 → 268 | 53 / 25 |
| x1zu… (3) | 1 782 → 558 | 8 367 → 1 399 | 54 / 23 |
| CxGA… (7) | 1 882 → 893 | 7 651 → 2 264 | 55 / 22 |
| 6fsi… (18) | 1 671 → 1 521 | 7 493 → 6 598 (plus rapide aux 8 essais) | 54 / 23 |
| EgSK… (24) | 2 618 → 2 616 | 6 445 → 6 319 (minimums 6 187 et 6 181) | 54 / 23 |

Refus : 22 à 30 indications de l'index refusées par lecture (la borne de
16 par flux : les sondes des jours lointains, redemandées à l'appel
suivant, bien avant que la lecture n'atteigne ces jours). Ce sont les
seuls refus de la file : 0 indication de la lecture anticipée refusée,
0 cédée, 0 périmée, index actif comme coupé ; elle garde donc tout son
budget. Leur coût ne se voit pas : le gain reste celui du tableau.
Pendant ces mesures la machine était très chargée (autres processus,
attente d'E/S 20 %) : des essais isolés prennent 3 à 10 fois plus de temps
dans les deux modes, d'où les médianes sur essais alternés.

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

### Après la deuxième revue (descripteurs, équité, recul)

Mêmes conditions (store de 24 h, à froid, 5 ms par lecture bloquante,
médiane de 5, machine chargée par d'autres processus ; `main` → version
d'avant cette correction → actuelle ; `research/slowdisk`,
`concurrent_cost`). Le cycle de 60 tokens (`CYCLE=1`, un seul thread) prend
60 tokens actifs sur les 2 jours du store (rangs 41 à 100 par taille de
blocs), le cycle de 5 wallets les 3 wallets de `bench.sh` et 2 autres :

| Cas | temps total (ms) | lectures une à la fois |
|---|---|---|
| 1 lecteur | 1 923 → 1 773 → 1 534 | 127 → 65 → 65 |
| 3 lecteurs | 1 928 → 1 570 → 1 497 | 129 → 79 → 76 |
| 7 lecteurs | 1 818 → 1 837 → 1 486 | 86 → 71 → 67 |
| 60 tokens, un thread | 20 246 → 13 899 → 13 508 | 3 128 → 1 880 → 1 884 |
| 5 wallets, un thread | 2 897 → 2 406 → 2 354 | 290 → 193 → 192 |

Le recul de l'examen des pas (0,5 ms, puis 1, puis 2 ms) ne réduit pas le
gain de la lecture anticipée. Les empreintes SHA-256 sont identiques dans
les trois versions. À chaud, temps CPU du thread lecteur (médiane de 15) :
token actif 1 038 → 1 029 → 1 027 ms, wallet actif 732 → 735 → 741 ms
(dans le bruit : ±25 % d'un tour à l'autre sur cette machine chargée).

Temps CPU du thread d'indications (banc direct de la file, 256 indications
en attente sur 64 fichiers froids, médiane de 5) : lectures en file tout le
temps, 6,5 ms par seconde → 0 (il dort jusqu'à ce que la dernière lecture
soit prise) ; en envoyant des pas aussi vite que la limite le permet,
≈ 60 à 70 µs par pas avant comme après (surtout le travail du noyau pour
`posix_fadvise`), soit 70 à 85 ms par seconde à ≈ 1 200 pas par seconde.
Dans `concurrent_cost`, 2 à 7 ms par seconde de lecture.
