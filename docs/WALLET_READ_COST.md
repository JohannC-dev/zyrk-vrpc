# Coût de lecture d'un wallet et stockage THP2 : mesures et refonte proposée

Date : 2026-11-09. Recherche en lecture seule sur la prod. Aucune écriture, aucun
redémarrage, aucun déploiement. Les prototypes tournent en local, sur
24 vraies heures copiées depuis la prod, du 2026-11-06 16h au 2026-11-07 15h UTC.

## En bref

- **Le temps de lecture d'un wallet part à 95 % dans le décodage de blocs entiers.**
  Pour lire un trade, il faut aujourd'hui décompresser et parcourir tout le bloc
  de son token, en moyenne 143 lignes par trade utile. SQLite, `plan()` et
  `reload_hours` ne pèsent qu'environ 1 % du temps.
- **`wallet_trades` dans SQLite est le poste le plus mal payé du stockage.**
  Il coûte 40 octets par trade, soit 33 Mo par heure, presque autant que les
  blocs eux-mêmes (39 Mo/h). Pourtant il ne rend pas la lecture rapide. La même
  information tient en **2 Mo par heure** dans un petit fichier trié par wallet.
- **Prototype mesuré de bout en bout**, avec le vrai lecteur `ColumnsReader` sur
  les données réelles : un fichier `wallets.t2` par heure, avec les lignes triées
  par wallet et réduites aux seuls champs lus.
  - bot `haqq…`, 24 h : **1 207 ms → 60 ms**, 20 fois plus rapide ;
  - petit wallet `5nG…` : **126 → 14 ms** ;
  - lectures de token : **inchangées**, leur code n'est pas touché ;
  - résultats identiques, octet pour octet, sur 18 combinaisons de wallet, de
    fenêtre et de sens achat/vente.
- **90 jours de rétention tiennent sous 200 Go.** Le design actuel donnerait
  environ 183 Go à 90 jours, sans marge. L'architecture cible tient en
  **environ 139 Go**, tout en rendant les lectures de wallet 10 à 20 fois moins
  chères. Une variante « stockage minimum » descend à environ 92 Go.

## 1. Inventaire complet du volume (prod, 2026-11-09 vers 10h15 UTC)

Mesures directes sur le serveur, en lecture seule. Les tailles des tables SQLite
ont été obtenues en lisant les pages du fichier sans verrou (script
`research/scripts/sqlite_census.py`). La somme des tables tombe à 1,5 % près sur
la taille du fichier.

| Partie | Taille aujourd'hui | Détail |
| --- | ---: | --- |
| `hours/*/blocks.t2` | **27,45 Go** | 729 heures ; 37,7 Mo/h en moyenne, 38,6 Mo/h sur les 14 derniers jours ; 43 à 49 octets par ligne ; ≈ 875 000 lignes par heure |
| `hours/*/sigs.bin` | 0,10 Go | 51 Mo/h, gardé environ 2 h puis supprimé |
| `index.sqlite` | **16,51 Go** | fichier entier, `journal_mode=DELETE` |
| · `wallet_trades` | 12,04 Go | 304 M lignes pour **380 heures seulement**, du 10 au 24 octobre non indexé ; 39,6 o/trade |
| · `wallet_trades_wallets` | 0,67 Go | 48 M lignes |
| · `token_days` + index `day` | 1,75 Go | 2,1 M lignes ; les bougies (`curves`) dominent, avec 260 000 pages de débordement |
| · `wallet_days` | 1,38 Go | 25,8 M lignes |
| · `keys` | 0,88 Go | 18,6 M adresses, 47 o par adresse ; **jamais purgé pour les wallets** |
| · `blocks`, `hours`, `meta`, `gaps` | 0,02 Go | |
| `addrs.bin` | 0,61 Go | 19,2 M adresses ; +8 700 par heure, mesuré entre deux scellements |
| `live/sealed/` | **10,4 Go** | 48 journaux d'environ 200 Mo, gardés 48 h ; le contrat n'en demande que 60 s (`CONTRACT.md`) |
| `live/` (heure ouverte) | 0,14 à 0,2 Go | |
| `tmp/` | **4,49 Go** | dont **4,0 Go de restes du 2026-10-07**, hors rétention, abandonnés ; plus 0,5 Go de préparation d'archive en cours |
| `funrun.sqlite` (+ WAL) | 27 Mo | |
| `functions.sqlite` (+ WAL) | 13 Mo | |
| index live partagé de funrun | 33 Mo en RAM | tmpfs de 512 Mo au plus ; 90 à 175 Mo par heure ouverte d'après `FUNRUN_V2.md` ; pas sur le disque |
| **Total disque** | **≈ 60 Go** | `du` : 56 Gio |

Mémoire : le collecteur `thp2-live` occupe 6,2 Gio, car il charge toute la table
`keys` en mémoire au démarrage (`open_rw`). Ce coût grandit avec le nombre
d'adresses.

### Croissance par jour et projection à 90 jours

Je multiplie les débits par heure mesurés par 2 160 heures. Les débits sont ceux
des 14 derniers jours, ou de toute la rétention quand une table n'a pas
d'historique propre.

| Partie | Par jour | 90 jours, design actuel |
| --- | ---: | ---: |
| blocs | 0,93 Go | 83,4 Go |
| `wallet_trades` + `wallet_trades_wallets` (indexation complète) | 0,80 Go | 72,1 Go |
| `token_days` | 0,058 Go | 5,2 Go |
| `wallet_days` | 0,045 Go | 4,1 Go |
| `keys` + `addrs.bin` | 0,017 Go, **sans limite** | 2,8 Go |
| `live/sealed` (48 h) | fixe | 10,4 Go |
| `tmp/` (s'il n'est pas nettoyé) | fixe | 4,5 Go |
| divers (heure ouverte, signatures, funrun, tables `blocks`/`hours`) | — | 0,5 Go |
| **Total** | **≈ 1,85 Go** | **≈ 183 Go** |

Le design actuel passe donc tout juste sous 200 Go à 90 jours. Mais
`index.sqlite` atteindrait environ 82 Go, la marge serait de 17 Go, et une hausse
de trafic de 10 % suffirait à dépasser. Le volume actuel en heures et en lignes
est stable depuis un mois (`research/results/hours.txt`).

## 2. Où part le temps de lecture (mesures exactes)

Banc : `crates/history-columns/examples/wallet_cost.rs`. Il appelle le vrai
`ColumnsReader::read_hour` heure par heure, comme un invité funrun. Les minuteurs
ne sont actifs qu'avec la feature `profile`, ajoutée pour l'occasion. Données :
le store local construit à partir des 24 heures réelles. Machine de
développement ; la prod est environ 1,3 fois plus lente (1,4 à 1,9 s mesurées
en prod pour le même wallet).

**Wallet `haqq6qnV…`, 24 h, 13 427 trades, meilleur de 5, total 1 166 à 1 207 ms :**

| Étape | ms | Part |
| --- | ---: | ---: |
| décodage `packed2::project`, qui parcourt toutes les colonnes de chaque bloc | 858 | 74 % |
| décompression zstd | 243 | 21 % |
| `select` (lignes, opérations, colonnes) | 18 | 1,5 % |
| résolution du dictionnaire | 14 | 1,2 % |
| `pread` | 14 | 1,2 % |
| SQLite : `plan()` par heure, avec `wallet_trades` et `blocks` | 7,7 | 0,7 % |
| plan global (couverture, postings, `ready_range`) | 5,3 | 0,5 % |
| `reload_hours` | ≈ 0 | — |

Il faut lire 2 256 blocs et décoder 1 923 416 lignes, soit **143 lignes décodées
par trade utile**. Le coût par ligne inutile est de 0,45 µs.

**Wallet `5nG1Hzde…`, 24 h, 77 trades seulement : 126 ms.** Il faut décoder
193 267 lignes, soit **2 510 lignes par trade**. Ses trades tombent dans les
blocs de 8 192 lignes des gros tokens. Sur 7 jours, on retrouve l'ordre de
grandeur des 4,2 s mesurées en prod.

**Tokens, mêmes 24 h :**

| Token | Opérations | Temps |
| --- | ---: | ---: |
| le plus gros | 288 124 | 775 ms, soit 2,7 µs par opération utile |
| 1 % le plus actif | 4 978 | 13 ms |
| 10 % le plus actif | 208 | 2,8 ms |
| médian | 7 | 7,4 ms |

Pour un token, presque tout ce qui est décodé est utile. Le coût est donc normal.

**Conclusion.** L'index dit bien où se trouve chaque trade. Mais un bloc
`packed2` est rangé en colonnes compressées en un seul morceau : pour lire une
ligne, il faut parcourir toutes ses colonnes. Ce n'est ni SQLite, ni le plan,
ni le niveau de zstd qui coûte, c'est le **rangement par token**.

## 3. Ce qui pèse dans les blocs

`examples/field_cost.rs` réencode 140 blocs réels en retirant un champ à la fois
(`research/results/field_cost.txt`). Cinq nombres font **48 % des octets** :

| Champ | Part | Octets par ligne |
| --- | ---: | ---: |
| `priceUsd` | 14,9 % | 7,5 |
| `tokenAmount` | 10,2 % | 5,1 |
| `tokensInPool` | 8,9 % | 4,5 |
| `quoteAmount` | 7,9 % | 3,9 |
| `quoteInPool` | 7,4 % | 3,7 |

Viennent ensuite `txSigner` (4,1 %), les horodatages (3,3 + 3,3 %) et
`_liveLine` (2,8 %). Les adresses sont déjà bien compressées grâce au
dictionnaire global.

Conséquences :
- **Le niveau de zstd ne change presque rien** sur la taille : niveau 1 = +2,5 %,
  niveau 19 = −5,1 %. L'information est réellement dans ces nombres.
- **Piste audacieuse, mesurée mais pas prototypée.** Deux familles de champs se
  prédisent en partie :
  - `priceUsd` se recalcule exactement à partir de `priceSol` et du cours
    SOL/USD de la minute dans 60 % des lignes ;
  - les réserves du pool (`tokensInPool`, `quoteInPool`) s'enchaînent exactement,
    à partir de la réserve précédente et du montant échangé, dans 53 à 60 % des
    cas.

  Un codage « prédiction + écart », toujours sans perte, gagnerait environ
  10 à 17 % des blocs, soit 8 à 14 Go à 90 jours. C'est complexe, à garder pour
  plus tard.

## 4. Propositions

Les chiffres de vitesse viennent des prototypes : moyenne de trois heures
réelles (`layout_proto.rs`, `block_cut.rs`) ou bout en bout sur 24 h
(`wallets.t2`). Pour les tailles, je calcule des ratios sur ces trois heures,
puis je les applique au débit de prod de 38,6 Mo/h.

| # | Proposition | Gain de lecture | Stockage | **Stockage 90 j** | Coût d'écriture (collecteur) | Risque, complexité | Migration |
| --- | --- | --- | --- | ---: | --- | --- | --- |
| P0 | **Ménage** : vider `tmp/` des restes du 07/10 et le nettoyer au démarrage ; garder `live/sealed` **2 h** au lieu de 48 h | aucun | −14 Go tout de suite (4,0 + 10,0) | −14 Go | aucun | très faible : le contrat demande 60 s | aucune |
| P1 | **Remplacer `wallet_trades`, `wallet_trades_wallets` et `wallet_days` par un fichier de postings par heure** (wallet → bloc, position, op), trié par wallet et compressé | identique à aujourd'hui ; le plan SQLite (≈ 1 %) disparaît | 2,0 Mo/h au lieu de 33,4 + 1,9 Mo/h ; **−94 %** | **3,9 Go au lieu de 76,2 Go** | un fichier à écrire au lieu d'environ 1 M d'insertions aléatoires dans une transaction qui bloque les lecteurs ; voir § 5.3 | faible : même information | fichiers construits à partir des blocs, sans verrou SQLite ; heures du 10 au 24/10 comprises |
| P2 | **Copie par wallet `wallets.t2`** : lignes triées par wallet, **réduites aux 22 champs lus** (funrun **et** route HTTP) | `haqq` **×20** (1 207 → 60 ms/24 h), `5nG` ×9 ; tokens inchangés | tous les wallets : 0,93 × blocs (répertoire compris) | +77 Go (inclut P1) | ≈ 25 s CPU/h (prototype non optimisé) | moyen : un 2ᵉ format à maintenir | fichier par heure, comme P1 |
| P2a | **Copie pour les wallets actifs seulement** (≥ 20 lignes dans l'heure : 7 200 wallets, **63 % des trades**), postings P1 pour les autres | identique à P2 pour les bots ; les petits wallets passent par les blocs | 0,53 × blocs, plus P1 | **+48,4 Go (inclut P1)** | ≈ 4 s CPU/h | moyen | comme P1 |
| P3 | **Plafonner les gros tokens à 2 048 lignes par bloc** au lieu de 8 192 (réglage `max_block_rows`) | `haqq` −24 %, `5nG` **−56 %**, gros token −12 % | +2,2 % | +1,8 Go | un peu moins de CPU | très faible : même format | aucune ; les nouvelles heures suivent |
| P3' | idem à 1 024 lignes | `haqq` −51 %, `5nG` −76 %, gros token −17 % | +5,7 % | +4,8 Go | idem | très faible | aucune |
| P4 | **Recompresser à froid les heures de plus de 2 jours** en zstd 19, mêmes trames `packed2` | décompression 40 % plus rapide (151 contre 251 ms/h) | −5,1 % | −4,3 Go | 15,7 s CPU/h une fois, en tâche de fond | moyen : `data_bytes` change, donc la révision aussi ; à traiter comme une réparation | tâche de fond heure par heure |
| P5 | Blocs de 128 lignes avec dictionnaire zstd par heure | `haqq` ×3, gros token +5 % | +10,4 % | +8,7 Go | + entraînement du dictionnaire | moyen | réécriture de toutes les heures |
| P6 | « packed3 » : table des décalages de colonnes, pour sauter une colonne sans la parcourir | `project` est 74 % du coût ; gain estimé ×2 à ×3, **non prototypé** | ≈ 0 | ≈ 0 | faible | moyen : nouveau format de trame | réécriture |
| P7 | Codage prédictif des prix et réserves (§ 3) | ≈ 0 | −10 à −17 % des blocs, **potentiel mesuré, non prototypé** | −8 à −14 Go | CPU modéré | élevé : exactitude bit à bit | réécriture |
| P8 | Sortir `token_days.curves` de SQLite vers un fichier par jour | ≈ 0 | les blobs ne se compressent pas (+1,6 % avec zstd 19), mais SQLite fait gonfler leur taille d'environ ×2 | −2,6 Go | faible | moyen : touche `volumeSearch`, `tokenTotals` et bougies | réécriture des jours |
| P9 | `keys` → table de hachage mappée sur `addrs.bin`, au lieu d'un B-tree et d'une HashMap en mémoire | ≈ 0 | −0,9 à −1,4 Go | −1,4 Go | **RAM du collecteur : −5 Go** | moyen | reconstruction de la table |
| P10 | Cache partagé de blocs décompressés entre sandbox | après P2, il ne reste que 2,5 ms/h à gagner pour un bot | 0 disque, mais de la RAM | 0 | aucun | moyen | — |
| P11 | lz4 pour les données chaudes | zstd ne pèse que 21 %, et moins encore après P2 | +40 % ou plus | +30 Go | — | — | **rejeté** |
| P12 | Ranger tout par wallet **à la place** du rangement par token | un token serait éparpillé dans des milliers de trames : régression | — | — | — | — | **rejeté** |
| P13 | Tri secondaire par trader dans le bloc d'un token | `haqq` ×4,5 | **+23 %** : casse les deltas des nombres | +19 Go | — | — | **rejeté** au profit de P2 |
| P14 | Réduire la rétention | — | — | — | — | — | **inutile** : 90 jours tiennent |

Lectures non modifiées par ces propositions, avec leur stockage compté dans le
budget :
- `volumeSearch`, `tokenTotals` et les bougies lisent `token_days` ;
- les heures ouvertes passent par les journaux et l'index live ;
- les signaux sont live.

Seule la route HTTP `/v1/wallets/...` (`serve::wallet_index`) doit adopter
`wallets.t2`. Elle n'utilise que les mêmes 22 champs (`ops::row_ops`), donc la
copie réduite lui suffit.

## 5. Prototypes et chiffres

### 5.1 Variantes de rangement (3 heures réelles, `layout_proto.rs`)

Moyenne par heure : 862 788 lignes, 879 769 trades, 129 661 traders. Blocs
actuels : 42,9 Mo.

| Variante | Taille par heure | `haqq` ms/h (lignes décodées) | Gros token ms/h | `5nG` ms/h |
| --- | ---: | ---: | ---: | ---: |
| actuel (blocs par token) | 42,9 Mo | 51,0 (75 757) | 22,4 | 5,8 |
| actuel en zstd 19 | 40,7 Mo | — | — | — |
| postings seuls (bloc, position, op) | **2,0 Mo** | (= actuel) | — | — |
| postings + sens + horodatage | 5,2 Mo | | | |
| copie wallet, toutes colonnes | 55,1 Mo | 1,75 | inchangé | 0,54 |
| **copie wallet, 22 champs** | **37,5 Mo** | **1,49** (1 024) | inchangé | 0,39 |
| copie wallet, 22 champs, actifs ≥ 20 | **22,9 Mo** | 1,49 | inchangé | via les blocs |
| blocs de 128 lignes + dictionnaire | 47,4 Mo | 16,8 | 23,4 | 0,52 |
| blocs de 128 lignes, triés par trader + dictionnaire | 52,8 Mo | 11,2 | 23,4 | 0,25 |

### 5.2 Taille maximale des blocs (`block_cut.rs`, 3 heures)

| Maximum de lignes | Taille | `haqq` | `5nG` | Gros token |
| ---: | ---: | ---: | ---: | ---: |
| 8 192 (actuel) | 42,5 Mo | 67,7 ms | 9,3 ms | 24,6 ms |
| 2 048 | 43,5 Mo (+2,2 %) | 51,3 | 4,1 | 21,7 |
| 1 024 | 44,9 Mo (+5,7 %) | 33,2 | 2,2 | 20,4 |
| 512 | 46,4 Mo (+9,2 %) | 30,5 | 1,3 | 22,7 |

### 5.3 Prototype de bout en bout : `wallets.t2` dans le vrai lecteur

- Format : `src/wallet_file.rs`.
  - Trames zstd de 1 024 lignes réduites, triées par (wallet, token, ligne).
  - Un répertoire par paquets de 512 wallets : pour chaque wallet, son nombre
    d'entrées, puis le bloc et la position de chaque ligne dans `blocks.t2`.
    Ils servent pour les signatures et pour l'identifiant d'une ligne sans
    numéro de ligne fournisseur.
- Lecteur : `crates/history-columns/src/sealed.rs`, fonction
  `wallet_file_hour`. Elle passe par le même `Scan::row` que le parcours des
  blocs, donc applique les mêmes filtres et le même comptage des rejets. On la
  désactive avec `THP2_WALLET_FILE=0`.
- Construction : `examples/build_wallet_files.rs`, sur les 24 heures.

**Taille** : 994 Mo pour 1 072 Mo de blocs, soit **0,927 × blocs**. Le
répertoire, qui contient en fait les postings, pèse 3,1 à 3,7 Mo par heure.

**Équivalence** : 18 lectures (2 wallets × 3 sens × 2 fenêtres, dont une à
bornes non alignées sur l'heure) donnent des lots identiques. Les adresses sont
comparées en texte.

**Temps** (vrai `ColumnsReader`, meilleur de 5, 24 h) :

| Lecture | Avant | Après | Lignes décodées avant → après |
| --- | ---: | ---: | --- |
| `haqq…`, 13 427 trades | 1 207 ms | **59,6 ms** | 1 923 416 → 34 816 |
| `5nG…`, 77 trades | 126 ms | **13,7 ms** | 193 267 → 19 456 |
| tokens | inchangé | inchangé, même code | |

Détail après passage à `wallets.t2`, pour `haqq` :

| Étape | ms |
| --- | ---: |
| ouverture du fichier et recherche du wallet | 4,5, soit 0,19 ms/h |
| zstd | 5,6 |
| `project` | 17,3 |
| dictionnaire | 9,6 |
| `select` | 15,4 |
| plans | 3,7 |

Le coût restant est surtout la construction des colonnes, à peu près
incompressible.

### 5.4 Coût d'écriture du collecteur

Aujourd'hui, en prod (journaux de `thp2-live`), un scellement d'heure prend
**251 à 290 s**, et un import d'archive 264 à 289 s. Le chemin `append_hour`
écrit dans **une seule transaction** :
- les clés ;
- `token_days` ;
- `wallet_days`, en lecture-modification-écriture de ≈ 130 000 wallets ;
- ≈ 1 M lignes `wallet_trades`, à des clés dispersées.

Le tout se fait en journal `DELETE`, avec le cache SQLite par défaut de 2 Mo.

J'ai mesuré la seule part de `wallet_trades` avec `examples/wt_write_cost.rs`,
sur un disque NVMe local, avec une table remplie à l'échelle de la prod :
- **300 heures** (273 M lignes, 9,1 Go, 33 o par ligne). Les wallets et
  positions sont réels ; les numéros de ligne, horodatages et sens sont
  synthétiques.
- Une heure de plus est insérée comme dans `append_hour` : 1,15 M trades dans
  l'ordre des blocs.

| Opération | Cache 2 Mo (défaut) | Cache 256 Mo |
| --- | ---: | ---: |
| insérer une heure dans `wallet_trades` | **18,5 s** | 12,6 s |
| pic du journal de rollback | **0,91 Go** | 0,76 Go |
| supprimer une heure (rétention) | 5,4 s | 7,5 s |
| pic du journal | 0,64 Go | 0,61 Go |

Pendant ce temps, en journal `DELETE`, les lecteurs sont bloqués dès que le
cache déborde ou que le commit commence. Ils répondent alors `storage_busy`
après 5 s.

À 90 jours, la table serait 7 fois plus grosse : les insertions seraient plus
dispersées et plus lentes. Le disque de la prod est aussi plus lent que du NVMe
local, avec une pression d'E/S d'environ 12 % observée. Ces deux effets ne sont
pas mesurés.

Avec P1, cette partie devient un tri d'environ 1 M de triplets et l'écriture
d'un fichier de 2 Mo : moins d'une seconde, sans verrou. La rétention devient
la suppression d'un fichier.

## 6. Architecture cible et plan de migration

```text
hours/<YYYY-MM-DD-HH>/
  blocks.t2     par token, max_block_rows = 2048 (P3) ; zstd 9, puis zstd 19 après 48 h (P4)
  wallets.t2    répertoire = postings de TOUS les wallets (P1)
                + trames réduites des wallets ≥ 20 lignes dans l'heure (P2a)
                + révision de l'heure dans le pied de fichier
  sigs.bin      2 h (inchangé)
index.sqlite    hours, blocks, keys, token_days (bougies), gaps, meta
                (plus de wallet_trades, wallet_trades_wallets ni wallet_days)
addrs.bin       inchangé
live/           heure ouverte + live/sealed gardé 2 h (P0)
tmp/            vidé au démarrage (P0)
```

Lecture d'un wallet sur une heure scellée :
1. ouvrir `wallets.t2` et chercher le wallet dans la table des paquets
   (0,2 ms/h mesurées) ;
2. si le wallet a une copie : décoder 1 à 3 trames ;
3. sinon : lire ses quelques blocs par les postings, plus petits avec P3.

La liste des heures où un wallet a tradé ne vient plus de `wallet_days`. On
sonde chaque heure de la fenêtre : 0,2 ms × 168 h ≈ 32 ms pour 7 jours. Si c'est
trop, un petit bitmap wallet → heures par jour suffit, de l'ordre de 0,1 à
0,3 Go à 90 jours, non mesuré.

**Budget à 90 jours de l'architecture cible :**

| Partie | Go |
| --- | ---: |
| blocs : 83,4 × 1,022 (P3) × 0,949 (P4) | 80,9 |
| `wallets.t2` : postings 3,9 + copie des actifs 44,5 | 48,4 |
| `token_days` | 5,2 |
| `keys` + `addrs.bin` | 2,8 |
| live (heure ouverte + 2 h de journaux scellés) | 0,6 |
| `tmp` transitoire, signatures, `blocks`/`hours`, funrun | 0,8 |
| **Total** | **≈ 139 Go** (marge de 61 Go) |

Autres scénarios :

| Scénario | 90 jours | Lecture d'un bot sur 24 h | Petit wallet sur 24 h |
| --- | ---: | ---: | ---: |
| actuel | 183 Go | ≈ 1,2 s | ≈ 126 ms |
| stockage minimum (P0 + P1 + P3 + P4) | ≈ 94 Go | ≈ 0,9 s | ≈ 55 ms |
| **cible (P0 + P1 + P2a + P3 + P4)** | **≈ 139 Go** | **≈ 60 ms** | ≈ 55 ms |
| copie pour tous les wallets (P0 + P1 + P2 + P3 + P4) | ≈ 168 Go | ≈ 60 ms | ≈ 14 ms |

Les temps sont mesurés en local. La prod est environ 1,3 fois plus lente.

**Plan de migration**, chaque étape étant indépendante et réversible :

1. **P0, tout de suite.**
   - Supprimer `tmp/2026-10-07-*` : 4,0 Go.
   - Passer `SEALED_KEEP_MS` à 2 h, ce qui libère 10 Go en 2 jours.
   - Ajouter un nettoyage des répertoires de `tmp/` plus vieux que la rétention.
2. **P3, tout de suite.** Mettre `max_block_rows` à 2 048 dans `writer.rs` et
   `archives.rs`. Même format, aucun lecteur à changer. Les anciennes heures
   restent valides.
3. **P1 + P2a, écriture.** `seal_hour` écrit `wallets.t2` à côté de `blocks.t2`,
   avant le commit de la ligne `hours`, comme aujourd'hui pour `blocks.t2`.
   - La révision de l'heure est écrite dans le fichier.
   - `history2 build-wallet-files` construit les heures existantes, de la plus
     récente à la plus ancienne. Il ne prend aucun verrou SQLite : il lit les
     blocs et écrit un fichier temporaire, puis le renomme.
   - Durée locale : ≈ 45 s de décodage + ≈ 4 à 25 s d'écriture par heure, sur un
     seul cœur. Les 729 heures prennent ≈ 3 à 4 h avec 4 processus.
   - Cette étape couvre aussi les heures du 10 au 24 octobre, que la migration
     `wallet_trades` n'a jamais faites.
4. **Lecteurs.** `sealed.rs` (funrun) et `serve::wallet_index` (HTTP) lisent
   `wallets.t2` si sa révision est la bonne. Sinon ils gardent `wallet_trades`,
   puis le parcours des blocs : c'est la même règle de prudence qu'aujourd'hui.
5. **Quand toutes les heures ont leur fichier.**
   - Arrêter d'écrire `wallet_trades`, `wallet_trades_wallets` et `wallet_days`.
   - `DROP TABLE`, puis `VACUUM INTO` un nouveau fichier pendant une courte
     pause du collecteur. Il ne reste que ≈ 3 à 4 Go de données vivantes ;
     durée non mesurée. Puis bascule par renommage.
   - Sans `VACUUM`, les 13 Go libérés restent dans le fichier mais sont
     réutilisés.
6. **P4.** Recompression à froid, heure par heure, en tâche de fond.
   - Il faut décider avant si `data_bytes` sort de la révision : la
     recompression ne change pas le contenu, mais elle invaliderait les
     curseurs.
7. **Passer la rétention à 90 jours** une fois l'étape 5 faite.

## 7. Recommandation et ordre

1. **P0** : gain immédiat de 14 Go, sans risque.
2. **P3 à 2 048 lignes** : un seul réglage. Les petits wallets lisent 2 fois plus
   vite, les tokens un peu plus vite, pour +2 % de stockage.
3. **P1 + P2a : le cœur de la refonte.**
   - Les lectures de bots deviennent 20 fois moins chères.
   - Le poste le plus gros et le plus inutile de l'index disparaît : −72 Go à
     90 jours.
   - Le collecteur n'a plus à faire 1 M d'insertions aléatoires sous verrou à
     chaque heure.
   - Les lectures de token ne bougent pas.
4. **P4**, puis le passage à 90 jours.
5. Plus tard, s'il faut encore gagner : P8 et P9, ensuite P6 ou P7. Ce sont des
   formats plus profonds, à n'engager que sur mesure.

## 8. Ce qui reste incertain

- **Échantillon.** Les tailles relatives viennent de 3 heures réelles, et la
  mesure de bout en bout de 24 heures, toutes du 6 et 7 novembre. Le seuil
  « actif ≥ 20 » et la part de 63 % des trades peuvent varier d'un jour à
  l'autre.
- **Vitesse en prod.** Les temps sont mesurés sur la machine de développement.
  La prod est ≈ 1,3 fois plus lente d'après les chiffres fournis, et funrun
  ajoute la copie vers V8, non mesurée ici.
- **Prototype P2a.** Le prototype de bout en bout copie **tous** les wallets.
  La version « actifs seulement » avec repli sur les blocs n'est mesurée que dans
  le banc `layout_proto`. Le temps d'un petit wallet par les blocs vient de
  `block_cut` (max 2 048).
- **Coûts d'écriture.** Les temps de construction des prototypes incluent des
  copies de `serde_json::Value` inutiles. Dans `seal_hour`, les lignes sont
  déjà décodées et `row_trades` déjà calculé : le coût réel devrait être plus
  bas. Ce n'est pas mesuré.
- **Hypothèse de trafic.** La projection à 90 jours suppose un trafic constant
  (0,8 à 1 M lignes/h). `addrs.bin` et `keys` grossissent sans limite, de
  6 Go par an environ.
- **`VACUUM`.** Ni la durée de `VACUUM INTO`, ni la méthode exacte de bascule
  sur la prod ne sont mesurées.
- **Mesure des tables.** Le recensement des tables SQLite estime les lignes et
  les pages de débordement à partir de 300 feuilles par table. L'erreur sur le
  total est de 1,5 %.
- **P6 et P7.** Les gains sont estimés ou mesurés comme potentiel, pas
  prototypés.

## Reproduire

- Prod, en lecture seule :
  - `research/scripts/prod_hours.py` : table `hours` ;
  - `sqlite_census.py` : pages par table, sans verrou ;
  - `wallet_probe.py` et `export_slice.py` : extraction d'une tranche.
- Store local : `build_local.py`.
- Bancs dans `crates/history-columns/examples/` :
  - `wallet_cost` (feature `profile`), avec `COMPARE=1` pour l'équivalence ;
  - `layout_proto`, `block_cut`, `field_cost`, `build_wallet_files`,
    `wt_write_cost`.
- Résultats bruts : `research/results/`.

Branche research/wallet-read-cost, commit 2b6909c
