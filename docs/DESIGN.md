# Conception de l’API historique Pump.fun / PumpSwap

Mise à jour : 2026-11-09, stockage THP2 v2 (`wallets.t2`, index version 1).
`token-api` lit le magasin THP2 existant. La copie complète `serve.sqlite` et la
vérification RPC par `getBlock` sont retirées. Aucun déploiement n’a été
effectué pour cette modification.

## Architecture

```text
PumpAPI WS → thp2-live (history2 live), conteneur du compose rust sur Contabo
                 │
                 └→ THP2 : index, blocs, bougies, signatures temporaires, journaux, gaps
                          │ volume nommé thp2-data, lecture seule
                          ▼
                    token-api, contrat 2 sur /internal/v1
                    ├→ historiques et volumes depuis les heures scellées
                    └→ publication des nouvelles trames live, tampon mémoire borné
                          │
                          ▼
                    Phoenix : HTTP public, WebSocket, signaux, quotas
                          │
                          ▼
                    Convex : comptes, clés, limites, usage agrégé
                          ▲
                    Next.js : connexion, clés, administration
```

Tout tourne en conteneurs : le compose `rust` lance `thp2-live` (seul écrivain)
et `token-api` (lecture seule) sur le même volume nommé `thp2-data`.
Le lecteur du format est partagé dans `src/thp2.rs` avec `history2`, qui garde
ses commandes de construction, vérification et `compare-archive`.

Phoenix n’accède ni aux fichiers ni à SQLite. Convex reste l’autorité des
comptes et des clés hachées. Next conserve la connexion Google via Convex Auth.
Ces composants et leurs politiques de compte ne sont pas modifiés.

## Décisions et conséquences

| Sujet | Comportement |
| --- | --- |
| Confiance | Politique de publication des archives PumpAPI ; aucune preuve RPC par opération. Le contrôle WS/archive de 1 064 958 événements sur une heure est documenté dans l’audit THP2 ; il ne prouve pas toutes les heures futures. |
| Historique | Lecture de `token_days`, `wallets.t2`, blocs compressés et dictionnaire existants. Seulement les heures scellées ; fenêtre par défaut arrêtée à leur fin. |
| Ordre et identité | Heure, ligne fournisseur, index du breakdown. La signature ne participe pas à l’identité. Une réparation peut changer les positions et les identités. L’ordre réel on-chain (index de transaction, rang dans la transaction, heure du bloc) est à part, dans `order.t2` ([ORDER.md](ORDER.md)). |
| Pagination | Curseur version 2, lié au périmètre et à la fenêtre. La révision de contenu de l’heure invalide les curseurs de listes après réparation, pas après recompression. Une pagination de volume doit être recommencée après réparation. |
| Signatures | Sidecar existant seulement ; `null` après retrait, normalement deux heures après la fin de l’heure. Aucun exemplaire durable dans l’API. |
| Volumes | Bougies THP2 exactes à l’échelle décimale 18, somme achats + ventes sur tous les pools du mint. Pas de net top-level et pas de reconstruction depuis un prix flottant. |
| USD | Les prix fournisseur et la valorisation d’une opération restent exposés quand présents. La recherche de volume USD est retirée car les bougies n’enregistrent pas cette valorisation. |
| Couverture | `gaps`, heures absentes, frontière de rétention, fin des heures scellées, normalisation incomplète rencontrée. Sans `allow_partial`, une fenêtre incomplète répond 409. |
| Publication | Nouvelles trames des journaux live ; positions et séquence en mémoire. Tampon de 10 000 événements, au plus 32 Mio de JSON. Perte détectée par `gap` ; Phoenix se recale sans replay. |
| Cumuls historiques | Dérivés des bougies retenues avec `asOfMs`. Complets depuis création seulement si celle-ci reste observable et si la couverture est complète. |
| Cumuls live | Créations observées par ce processus puis opérations reçues sans interruption détectée ; au plus 100 000 cumuls en mémoire. Après redémarrage ou perte, les garanties sont retirées. |
| Signaux | Seuil strict `prev < seuil ≤ cum` pour un événement éligible et un cumul complet. Les cumuls inconnus valent `null`, jamais un faux zéro complet. |
| Contrat | `X-Contract-Version: 2`, chemins `/internal/v1` conservés. La gateway refuse 1 ; bascule coordonnée requise. |
| Sauvegarde | Sauvegarde du magasin THP2 complet, collecteur arrêté. Plus de sauvegarde de service ni de migration `serve.sqlite`. |

## Stockage mesuré

Banc local reproductible :

```sh
cargo build --release --locked --bin history2 --bin token-api --example thp2_service_storage
target/release/examples/thp2_service_storage /tmp/thp2-service-storage 200000 1
```

Jeu **synthétique**, 200 000 opérations, 666 mints, 8 000 wallets, adresses et
signatures de longueur réelle et à forte entropie. Construction THP2 réelle,
vérification contre la source, retrait des signatures par le vrai outil.

| Stockage | Octets mesurés |
| --- | ---: |
| THP2 du jeu, signatures présentes | 19 364 420 |
| THP2 du jeu, signatures retirées | 6 564 420 |
| Coût THP2 sans signatures | 32,8221 octets/opération |
| Copie ou index ajouté par token-api | **0** |

Cinq passes de lectures token/wallet/volume/cumul ont conservé les SHA-256 et
les tailles de tous les fichiers. Le volume compte exactement 200 000
opérations à chaque passe. Une construction, cinq passes de requêtes, aucune
mesure de performance de production. Le protocole et les résultats bruts sont
[dans l’audit de stockage](../audits/token-api/README.md).

Avant le changement de mission, le schéma 3 complet avait été mesuré à
202 768 384 octets pour ces 200 000 opérations publiées, soit 1 013,84192
octets/opération. L’ancien résultat à environ 735 utilisait notamment des
signatures `sigN` et des wallets courts. Ce schéma et son banc ont été retirés.
La différence ne prétend pas à une équivalence des contrats : les garanties
RPC et plusieurs capacités décrites ci-dessous ont changé.

L’audit **réel** THP2 mesure 1 566 560 839 octets sur 48 h, signatures retirées.
Projection linéaire, **pas mesure sur 30 jours** : **23,50 Go**, plus zéro copie
API. Les signatures récentes, les journaux live/scellés (2 h), les temporaires,
les logs et les sauvegardes restent à ajouter. Le total réel sur Contabo n’a
pas été mesuré dans cette PR. Une ancienne base gardée pour rollback conserve
son coût disque tant qu’un opérateur ne la supprime pas.

## Index version 2 : blocs et bougies séparés

Les lignes de token, clé `(mint, day, hod)`, sont dans deux tables de même
clé : `token_blocks` (où sont les lignes du token : ce que lit la
planification d'une lecture) et `token_curves` (les bougies). En version 1,
une seule table `token_days` portait les deux, et la planification parcourait
des pages remplies de bougies : 2 717 pages lues à froid pour les 60 plus gros
tokens d'un magasin de 24 h, 71 après la séparation (`thp2.rs`,
`TokenLayout`).

Le collecteur passe un index version 1 en version 2 sans bloquer les
lecteurs : une transaction courte renomme `token_days` en `token_days_v1` et
crée les tables vides ; le matérialiseur déplace ensuite les lignes par lots
de 500 lignes ou 1 Mio, entre deux scellements (`split_step`), puis supprime
`token_days_v1` une fois vide. Après chaque commit, chaque clé est à un seul
endroit, et les lecteurs lisent les deux (union). Une ligne réécrite pendant
ce temps va dans les nouvelles tables. Les pages libérées sont réutilisées
par les lots suivants : le fichier ne grossit que d'environ un lot. Le
fichier ne rétrécit pas tout seul ; une copie compacte
(`drop-wallet-tables`) le fait.

## Bornes des lignes d'une heure (replays)

Une fenêtre de replay (`/internal/v1/replay/events`, replays de prix) lit ses
heures et une voisine de chaque côté, parce qu'une ligne peut être rangée
dans le fichier de l'heure voisine (gigue des archives du fournisseur,
lignes tardives du direct rangées dans la plus ancienne heure ouverte). Une
heure de tous les tokens se prépare en minutes : la fenêtre d'une heure en
préparait trois. Mesuré sur 24 h réelles : 9 lignes sur 21 656 216 sont hors
de l'heure de leur fichier, toutes dans `2026-11-07-14`, 15 à 16 ms avant.

La ligne `hours` porte donc, pour son fichier :

- `ts_min`, `ts_max` : le plus petit et le plus grand `timestamp` (entier,
  ms) des lignes, bornes comprises. C'est exactement le temps que filtre le
  replay : un item est gardé si `time.ms` est dans `[since, until)`, et
  `time.ms` est le `timestamp` de la ligne pour les opérations comme pour les
  événements de pool (`query::operation`, `query::pool_event`) ; une ligne
  sans `timestamp` entier ne donne aucun item. Bornes NULL s'il n'y a aucune
  ligne ou si une ligne n'a pas de `timestamp` entier.
- `norm_skips` : les opérations rejetées par un replay de tous les tokens
  (le `normalizationSkipped` de cette préparation, même règle que
  `Scan::row` : 1 par ligne sans `timestamp` ni ligne fournisseur, sinon les
  rejets de `ops::row_ops`). Les opérations de liquidité (`add`, `remove`,
  `changeLiquidity`, et `migrate`, `createPool`) ne sont jamais des rejets
  (`ops::pool_event_op`, règle 3 dans `meta.norm_skips_rules` ; les comptes
  d'une règle plus ancienne sont remis à NULL une fois par `migrate_index`,
  puis recomptés par le remplissage).

NULL veut dire « inconnu » : l'heure est lue comme avant. Calcul : pendant
la passe 1 du scellement (`seal_hour`), sur la ligne telle qu'elle sera
stockée (`as_stored`, celle dont le hash est vérifié contre les blocs
écrits : les lecteurs décodent exactement ces lignes), écrites par la même
instruction que la ligne `hours` (`HOURS_INSERT`), donc dans la même
transaction.

| Chemin qui publie ou réécrit une heure | Bornes | Pourquoi c'est sûr |
| --- | --- | --- |
| scellement direct, archives (rattrapage, `Prepared::publish`), réparation de trou, `remove-hours` + nouveau scellement, `build` | écrites (même `INSERT`) | calculées sur les lignes stockées de ce scellement |
| ancien binaire qui scelle ou rescelle | NULL | il nomme 7 colonnes ; les colonnes n'ont pas de valeur par défaut |
| recompression (collecteur, `recompress`, conversion froide d'`upgrade-hours`), découpe des blocs (`upgrade-hours`) | inchangées | mêmes lignes (chaque bloc réécrit est vérifié égal avant le commit), le commit vérifie que la ligne `hours` n'a pas changé |
| signatures supprimées (`drop_old_sigs`, `drop-sigs`) | inchangées | ni `timestamp` ni rejets ne dépendent de la signature |
| copie compacte (`drop-wallet-tables`) | copiées | `SELECT *` du schéma tel quel |
| relocalisation d'un fichier de blocs (balayage au démarrage) | NULL | les tailles des blocs ne prouvent pas que ce sont les mêmes lignes |
| rétention, `remove-hours` | supprimées avec la ligne | |
| remplissage (`fill-hour-bounds`, fil du collecteur) | écrites si NULL | relit tous les blocs (décodage des lecteurs) ; n'écrit que si la ligne `hours`, les blocs et le fichier (inode, taille, date) sont ceux lus |

Index : colonnes ajoutées (`ALTER TABLE ADD COLUMN`, NULL) par
`migrate_index` à toute version ; pas de nouvelle version (le découpage
version 2 en cours continue). Les anciens lecteurs ne les lisent pas ; les
nouveaux acceptent un index sans elles (bornes inconnues).

**Ce que token-api en fait** (`replay::plan_hours`). Les heures de la
fenêtre sont toujours lues. Une voisine est laissée de côté (ni préparée ni
fusionnée) si ses bornes prouvent qu'elle n'a aucune ligne dans
`[since, until)` : `ts_max < since` ou `ts_min >= until`. Après la fenêtre,
il faut aussi son `normalizationSkipped` (funrun marque les totaux depuis la
création incomplets quand une heure listée en a un) : elle n'est laissée de
côté que s'il est connu sans préparer (tous les tokens : `norm_skips` ;
une liste de tokens : seulement si `norm_skips = 0`), et elle reste listée
dans `hours` (`{"hour", "prepared": false, "normalizationSkipped"}`). Avant
la fenêtre, ce nombre n'a pas de lecteur : cette voisine est toujours dans la
première page d'un replay, avant tout item, quand funrun n'a encore aucun
total. Bornes et révision viennent d'une seule lecture de la ligne `hours`,
et ne servent que si cette révision est celle de la clé de cache de l'heure :
une heure rescellée n'est jamais jugée avec les bornes de son contenu
précédent.

Laisser de côté ne fait que retirer des heures de la liste d'une fenêtre :
une heure laissée de côté est préparée plus tard, entière, sous la même clé,
par une fenêtre qui en a besoin. Une heure prête laissée de côté est marquée
utilisée dans le cache (comme si elle avait été lue) : l'ordre d'éviction
reste celui qu'il aurait été, et aucune suite de requêtes ne prépare plus
d'heures qu'avant (vérifié préfixe par préfixe sur des suites aléatoires qui
débordent le cache, `tests/replay_prepare_cache.rs`). Items, ordre, curseurs,
couverture : identiques (`tests/replay_hour_bounds.rs`).

## Stockage v2 : `wallets.t2` par heure
## Stockage v2 : `wallets.t2` par heure

Les tables `wallet_trades`, `wallet_trades_hours`, `wallet_trades_wallets` et
`wallet_days` sont retirées de `index.sqlite` (index version 1), et
`token_days` passe à une ligne par heure. Le collecteur met à niveau un index
version 0 à son démarrage, en une transaction : colonne `hours.blocks_file`,
copie de `token_days` avec `hod = -1` (≈ 15 s mesurées à l'échelle de la prod,
pendant lesquelles les lecteurs attendent, une seule fois). Chaque heure
scellée porte à la place un fichier `hours/<heure>/wallets.t2`, écrit avec
`blocks.t2`, avant le commit de la ligne `hours`. Mesures, choix et budget :
[WALLET_READ_COST.md](WALLET_READ_COST.md).

```text
hours/<YYYY-MM-DD-HH>/
  blocks*.t2                  blocs par token, 2 048 lignes au plus par bloc (P3) ;
                              zstd 9, puis zstd 19 deux jours après la fin de l'heure (P4) ;
                              blocks.t2 au scellement, puis blocks-z9-<n>.t2 ou
                              blocks-i19-<n>.t2 à chaque réécriture (nom unique ;
                              « i19 » : zstd 19, adresses en clair dans les trames.
                              L'ancien nom blocks-z19-* désigne des trames qui
                              renvoient vers addrs.bin, réécrites par la recompression)
  wallets.t2                  postings de tous les wallets (P1)
                              + copie des wallets actifs (P2a) + révision de l'heure
  sigs.bin                    2 h (inchangé)
  order.t2                    ordre on-chain des lignes (history2 order-hours, ORDER.md)
index.sqlite                  lien symbolique vers index/index-<génération>.sqlite
index/                        l'index (WAL) avec son -wal et son -shm : seul
                              dossier que les lecteurs écrivent (le -shm)
                              hours (+ blocks_file), blocks, keys, gaps, meta,
                              token_days : une ligne par (token, jour, heure)
```

**Entrées.** Une entrée par couple (wallet, ligne fournisseur) où le wallet est
le trader d'une opération `buy` ou `sell` de la ligne, opérations rejetées par
la normalisation comprises (règle `wallet_trades::row_trades`). Elle donne la
position `(bloc, rang)` de la ligne dans les blocs.

**Fichier.** `frames de copie | répertoire | table des frames | table des
paquets | révision | pied` (`src/wallet_file.rs`).
- Répertoire, par paquets de 512 wallets compressés en zstd : pour chaque
  wallet, son nombre d'entrées, un drapeau « copié », puis ses entrées dans
  l'ordre des lignes fournisseur (ligne et bloc en écart avec l'entrée
  précédente, puis le rang). La table des paquets en mémoire donne le paquet d'un wallet par
  recherche dichotomique : une recherche coûte une lecture et une
  décompression d'un paquet de quelques Kio.
- Copie : un wallet d'au moins 20 entrées dans l'heure (`ACTIVE_ROWS`) a ses
  lignes recopiées, contiguës, dans l'ordre des lignes fournisseur, réduites comme dans les blocs et limitées aux
  22 champs lus (`KEEP`, les champs de `ROW_SPEC`, qui sont aussi ceux d'un
  item HTTP). Trames packed2 de 1 024 lignes, adresses dans le dictionnaire
  global (`addrs.bin`).
- Pied : la révision de contenu de l'heure (`thp2::content_revision`, SHA-256
  de `nom:lignes:blocs:reçu`) et le niveau zstd. Un lecteur n'utilise le
  fichier que si sa révision est celle de la ligne `hours` courante.

**Révision de contenu.** Elle change à toute réparation ou nouveau scellement
de l'heure, pas à la recompression (P4), qui ne change que `data_bytes`,
`blocks_file` et les positions des trames dans le fichier. Les curseurs de
listes portent un préfixe de cette révision : ils survivent à la
recompression, pas à une réparation. Le contrôle de cohérence des lecteurs
(plan, ouverture des fichiers, relecture de la ligne `hours`) compare toute la
ligne, `blocks_file` et `data_bytes` compris.

**Lecture d'un wallet sur une heure scellée** (HTTP `query::page` et funrun
`history_columns`, même règle) :
1. ligne `hours` de l'heure, puis `wallets.t2` s'il porte sa révision ;
2. wallet absent du répertoire : rien dans l'heure ;
3. wallet copié : ses 1 à 3 trames de copie ; les signatures viennent de
   `sigs.bin` par `(bloc, rang)` ;
4. sinon : ses seules lignes, dans ses seuls blocs (décodage partiel) ;
5. sans fichier courant (reconstruction en attente, course avec une
   réparation) : tous les blocs de l'heure. Le résultat est le même, plus lent.

Chaque ligne lue par les postings ou la copie est vérifiée : le wallet doit
y être trader d'un achat ou d'une vente, sinon la lecture échoue (« out of
sync ») au lieu de renvoyer un autre trade. `Scan::row` applique ensuite les
filtres et le décompte des rejets du parcours des blocs : ordre `(heure,
ligne, op)`, identifiants `heure:ligne:op`, couverture, `normalizationSkipped`
et curseurs sont ceux du parcours des blocs. Les heures d'un wallet ne
viennent plus de `wallet_days` : toutes les heures stockées des jours autour
de la fenêtre (même plage qu'avant) sont sondées dans leur `wallets.t2`.
Une page HTTP lit les lignes du wallet dans l'ordre des lignes fournisseur,
à partir de la ligne de son curseur, par groupes de 256, et s'arrête dès
qu'elle est pleine : les lignes suivantes ne portent que des opérations
postérieures. Une page d'un très gros bot (50 000 lignes dans l'heure) ne
décode donc que ses lignes, comme l'ancien chemin `wallet_trades`. funrun lit
l'heure entière. `workCost` d'une page wallet : `blocksRead`,
`journalFramesDecoded`, `walletFileHours` (heures servies par le fichier) et
`walletFramesRead`.

**`token_days` par heure.** La clé devient `(mint, day, hod)` : sceller une
heure **insère** une ligne par token actif (≈ 7 000) au lieu de réécrire le blob
du jour entier de chaque token, qui faisait écrire ~200 Mo de pages par heure.
Les lignes de la version 0 sont gardées telles quelles avec `hod = -1` (jour
entier). Les lecteurs fusionnent les lignes d'un jour dans l'ordre `hod`,
c'est-à-dire l'ordre fournisseur : la reconstruction des bougies dans l'ordre
lors d'un trou comblé (`merge_hour_curves`) n'existe plus. Une réparation
supprime les lignes de l'heure ; la découpe par minute ne reste que pour une
ligne `hod = -1`.

**Écriture sans bloquer les lecteurs.** L'index est en WAL
(`src/index_file.rs`) : un lecteur garde son instantané pendant un commit du
collecteur, et le commit n'attend aucun lecteur (en journal `DELETE`, avant,
le scellement attendait la fin du plus long instantané, puis le verrou
PENDING bloquait tout nouveau lecteur jusqu'à 60 s : 503
`history_unavailable` à chaque heure). Les écrivains s'attendent encore
entre eux. `append_hour` écrit toujours par petites transactions :
1. les nouvelles clés du dictionnaire (après `addrs.bin`) ;
2. les lignes `token_days` de l'heure, par 500 (`TOKEN_ROWS_PER_COMMIT`),
   invisibles tant que l'heure n'est pas publiée : les lecteurs ignorent une
   ligne `hod ≥ 0` dont l'heure est absente de `hours`
   (`Store::published`). Des lignes laissées par un scellement interrompu sont
   d'abord supprimées ;
3. `hours` et `blocks`, qui publient l'heure d'un coup.
La rétention fait l'inverse : `hours` et `blocks` d'une heure (qui la cachent),
puis ses lignes par 500, puis les clés des tokens sortis, par 500.

**Écriture.** `seal_hour` (scellement live, import d'archive, réparation,
`build`) alimente un constructeur en flux pendant l'écriture des blocs : les
lignes réduites sont déversées en zstd 1 dans `tmp/<heure>/`, puis relues par
groupes de 131 072 lignes copiées. La mémoire reste bornée. Le fichier est écrit sous
un nom temporaire puis renommé. `append_hour` n'écrit plus que `keys`,
`hours`, `blocks` et `token_days`, comme ci-dessus, avec un cache SQLite de
256 Mio pour que les lecteurs n'attendent que les commits. Les blocs sont
compressés en une trame zstd qui porte sa taille : les lecteurs la
décompressent d'un appel, sans tampon de fenêtre (sans quoi une trame zstd 19
coûtait deux fois plus cher à lire). Les journaux du collecteur indiquent
`wallet_file_seconds`, `wallet_file_bytes` et `index_seconds` par heure ;
`THP2_DEBUG_COMMIT=1` journalise la durée de chaque commit.

**Passage des heures existantes au format v2** : `history2 upgrade-hours OUT
[--workers N] [--max-hours N] [--force]` (alias `build-wallet-files`), de la
plus récente à la plus ancienne, une lecture de chaque heure :
- **découpe des blocs** à 2 048 lignes au plus. Les lignes et leur ordre ne
  changent pas, donc `sigs.bin` reste valable : un bloc trop grand est coupé
  en morceaux consécutifs selon la règle du scellement (lignes d'un token
  ensemble, tranches de 2 048 au plus, petits tokens regroupés). Le premier
  morceau garde l'identifiant du bloc, les suivants prennent des identifiants
  en fin d'heure ; `row_start` donne l'ordre des lignes ;
- **`wallets.t2`** construit pour ces nouvelles positions ;
- **zstd 19** directement pour les heures de plus de 48 h.

Le nouveau fichier de blocs est synchronisé (contenu, renommage, répertoire)
avant un commit court qui remplace les lignes `blocks` de l'heure, `hours`
(`blocks`, `data_bytes`, `blocks_file`) et les entrées `token_days` des blocs
coupés (lignes par heure ou jours entiers). `wallets.t2`, à la révision de
la nouvelle découpe (le nombre de blocs en fait partie), est installé juste
après, puis l'ancien fichier est supprimé. Une heure qui change pendant la
passe (réparation, rétention) n'est pas validée : rien de la passe ne reste.
Une heure déjà découpée ne reçoit que son `wallets.t2` s'il manque, avec la
même vérification de révision juste avant et juste après le renommage (un
fichier périmé, de toute façon, n'est jamais lu : sa révision ne correspond
pas). Reprise : une heure sans bloc au-dessus de la limite et avec un
`wallets.t2` courant est sautée. Une heure en erreur est journalisée et
comptée (`failed`, `hours_remaining`), la passe continue. Une seule commande à
la fois (verrou `live/build-wallet-files.lock`). Fils de calcul en priorité
CPU et E/S basse.

**Recompression (P4).** Quand il est à jour, le materializer recompresse, une
heure par passe et sur un fil de basse priorité, la plus ancienne heure finie
depuis plus de 48 h dont le fichier n'est pas `blocks-i19*` : chaque trame est
décodée puis réécrite avec ses adresses en clair (32 octets, plus aucun numéro
dans `addrs.bin`), dans un nouveau fichier au nom unique, vérifié trame par trame, synchronisé avec son répertoire, puis
le même commit court, enfin suppression de l'ancien. Un lecteur qui avait
ouvert l'ancien fichier le garde ; un lecteur qui ne l'a pas encore ouvert
refait son plan. `wallets.t2` est recompressé sur place (renommage durable,
même révision), ses trames de copie aussi réécrites en clair ; son pied de
fichier porte alors le drapeau `INLINE` (bit 8 du niveau zstd). Une heure dont la recompression échoue est journalisée puis
sautée (nouvel essai après 10 min, puis de plus en plus tard, jusqu'à un
jour), sans retenir les suivantes. `history2 recompress OUT` fait le même
travail à la main, collecteur arrêté.

**Durabilité.** Tout fichier installé par renommage (`wallets.t2`, fichiers de
blocs, dossier d'une heure d'archive) est synchronisé, puis son répertoire
l'est après le renommage ; un scellement synchronise le dossier de l'heure et
`hours/` avant le commit de l'index. Un fichier n'est supprimé qu'après le
commit qui ne le désigne plus.

**Index en WAL, générations.** `index.sqlite` est un lien symbolique vers
`index/index-<génération>.sqlite`, en `journal_mode=WAL`, `synchronous=FULL`
(chaque commit synchronise le WAL : une heure publiée survit à une coupure de
courant), `journal_size_limit` 64 Mio. Les conteneurs montent le magasin en
lecture seule et le seul sous-dossier `index/` en écriture : un lecteur en
lecture seule (`SQLITE_OPEN_READ_ONLY`) y écrit le `-shm` (ses marques de
lecture) ; s'il ne peut pas, il échoue à l'ouverture (« must be writable »)
au lieu de lire dans le mode de repli de SQLite. Exception voulue : funrun et
ses bacs à sable (qui exécutent du code non fiable) lisent dans le mode
`-shm` en lecture seule de SQLite (`allow_readonly_shm`), sans rien écrire.
Après chaque passe du materializer et chaque heure d'archive publiée :
checkpoint `PASSIVE`, puis `TRUNCATE` si plus aucun lecteur ne lit le WAL ;
la taille du WAL est journalisée (`index_wal`), avec un avertissement au-delà
d'1 Gio. Remplacer l'index (migration, `drop-wallet-tables`) crée une
nouvelle génération (un autre fichier, son propre `-wal`/`-shm`) puis
renomme le lien : jamais un `-wal` laissé à côté d'un fichier qui n'est pas
le sien. Les anciennes générations sont supprimées 10 min après le changement
de lien. Toute connexion qui écrit l'index tient le verrou
`index/write.lock` en partagé (`index_file::open_write`) et garde le `-wal`
et le `-shm` à sa fermeture (`SQLITE_FCNTL_PERSIST_WAL` : les lecteurs en
`-shm` lecture seule ne peuvent pas les recréer) ; remplacer le fichier
(migration, `drop-wallet-tables`) tient ce verrou en exclusif, si bien
qu'aucune écriture ne se perd dans un fichier remplacé. Un magasin de l'ancienne disposition (`index.sqlite` fichier,
journal `DELETE`) est lu comme avant ; `history2 live` le copie dans
`index/` au démarrage (copie octet par octet sous verrou de lecture, puis
lien), sauf si `upgrade-hours`/`recurve-hours` tourne ou si l'espace manque
(réessayé au démarrage suivant).

**Retrait des anciennes tables.** `history2 drop-wallet-tables OUT` copie
l'index sans les tables de la version 0, sous une transaction de lecture, dans
`index/compact.tmp.sqlite` (`index.sqlite.compact` dans l'ancienne
disposition), vérifie les comptes de lignes et `quick_check`, puis la publie
comme nouvelle génération (l'ancienne disposition : renommage sur
`index.sqlite`). Les lecteurs ne sont
pas bloqués. Ceux qui ouvrent l'index ensuite voient la copie ; le pool de
connexions de `history_columns` abandonne une connexion dont l'inode a changé.
La commande refuse de tourner si le collecteur tient ses verrous, si une heure
n'est pas passée par `upgrade-hours` (sauf `--force`), si un
`index.sqlite-journal` existe, ou si l'espace libre ne couvre pas la copie
(pages des tables gardées, mesurées par `dbstat`, + 10 % + 256 Mio). Sur
toute erreur, la copie est supprimée et l'index laissé tel quel.

**Ménage.** Les journaux scellés sont gardés 2 h après leur déplacement dans
`live/sealed/` (heure de modification posée au déplacement : une heure
scellée tard garde le sien aussi longtemps). Le materializer vide `tmp/` à son
démarrage, puis supprime à chaque passe les entrées de plus de 24 h. Au
démarrage, il retire aussi, dans chaque heure, les autres fichiers de blocs
quand celui que l'index désigne existe ; si celui-ci manque, il ne supprime
rien et repointe l'heure vers un autre fichier qui contient exactement ses
blocs (sinon il journalise un incident). Il retire les temporaires de plus
d'une heure (`*.t2.tmp`, `wallets.build.*`, `wallets.upgrade.*`,
`wallets.verify.*`) et les dossiers d'heure sans ligne dans l'index de plus
d'une heure. La rétention par défaut est de 30 jours, 60 au plus (`live/retention_days`, plafonné à 60).

**Lecture d'un fichier corrompu.** Le pied de `wallets.t2` est borné à ce que
le fichier peut contenir, et le nombre d'entrées d'un wallet aux octets
restants de son paquet (4 au moins par entrée) : un fichier tronqué ou
modifié donne une erreur, jamais d'allocation démesurée ni de panique
(testé sur des milliers de mutations aléatoires).

Décodage partiel : `Store::block_rows(hour, blk, &[pos])` et
`packed2::project`/`decode_rows` ne construisent les valeurs et ne résolvent
le dictionnaire que pour les rangs demandés (égalité avec `block()` testée
dans `tests/partial_decode.rs`).

## Vérifications et limites

Les tests Rust couvrent les lectures THP2, montants, prix, pagination fournisseur,
wallets, retrait des signatures, réparations et curseurs, couvertures, refus
d’un format futur, absence d’écriture, trames partielles, reprise, garanties
de signaux et arrêt réel du processus. Les tests Phoenix couvrent le contrat
2, le refus de 1 et la resynchronisation du flux, en plus des tests existants.

Les limites fonctionnelles sont explicites dans [API.md](API.md) et
[CONTRACT.md](CONTRACT.md) :

1. Les historiques HTTP attendent le scellement horaire. Le live est disponible
   par WebSocket ; il n’est pas encore dans les index historiques.
2. Le cumul depuis création n’est plus durable. La création purgée retire sa
   garantie historique. Un redémarrage retire les garanties live des tokens
   déjà créés ; leurs futurs franchissements ne sont pas garantis. Un seuil
   ciblé déjà atteint dans un historique scellé complet peut encore déclencher
   immédiatement lors de l’abonnement.
3. Le tampon live peut perdre des événements si la gateway reste trop longtemps
   en retard. Les trades et signaux manqués ne sont pas rejoués. Le plafond de
   cumuls mémoire entraîne leur réinitialisation, sans arrêt des trades.
4. La recherche USD n’est plus disponible. Pour une devise inconnue, les volumes
   utilisent l’échelle 18 et les cumuls historiques ne sont pas déclarés
   complets pour les signaux.
5. Aucun débit ni objectif de latence n’est validé sur Contabo. Les requêtes
   parcourant trop de blocs répondent `429 query_work_limit`. Les instantanés
   SQLite (WAL) ne retardent plus les commits du collecteur, mais un
   instantané long empêche le checkpoint de vider le WAL jusqu’à sa fin.
6. La compatibilité de déploiement requiert Rust et Phoenix du contrat 2. Les
   anciens clients doivent accepter les signatures nulles, le nouvel ordre,
   les nouveaux curseurs et les limites de cumul. Pas de façade prétendant
   servir encore le contrat canonique 1.

Le contrôle a posteriori `history2 compare-archive` et les réparations du
collecteur restent disponibles. Les outils RPC autonomes du dépôt, utilisés
pour les audits et tests du décodeur, ne font pas partie de `token-api`.
