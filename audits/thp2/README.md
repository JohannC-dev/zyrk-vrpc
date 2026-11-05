# THP2 : historique par token, courbes préagrégées et index wallet

Expérience du 4 novembre 2026 sur les **48 heures réelles** déjà importées
(2 et 3 novembre 2026 UTC, 39 715 953 événements fournisseur, 129 643 mints).
Le magasin est `data/thp2/` (ignoré par Git), **1 566 560 839 octets** pour les
48 h, signatures supprimées. Le jeu THP1 `data/pumpapi-2026-11-02_03/` a été
supprimé après construction ; ses rapports et receipts horaires (provenance,
SHA-256 des archives) sont copiés dans chaque heure (`source-report.json`,
`source-receipt.json`), avec le résumé et les manifestes. Rien n'a été
retéléchargé. Outil : `src/bin/history2.rs`, codec `src/packed2.rs`, règles de
domaine `src/history.rs`.

## Décisions prises

- Signatures complètes conservées **2 heures** seulement (dédoublonnage des
  reconnexions, enquête à chaud), puis supprimées (`drop-sigs`, automatique en
  live). Aucun usage au-delà : courbes, wallets, simulation et reprises reposent
  sur l'identité propre. Le slot, le mint, le trader, le signataire et les
  montants restent pour retrouver une transaction à la main.
- Après l'import initial, la source est le **WS PumpAPI** ; les archives ne sont
  plus utilisées.

## Ce qui occupait les octets (mesuré, heure 2026-11-03 12 h)

Coût zstd de chaque champ isolé (`examples/thp_analyze.rs`), sur 79 Mo :
`signature` 40,1 Mo (51 %), `breakdown` 17,5 Mo, `txSigner` 11,4 Mo, puis les
quantités et réserves (2–3 Mo chacune). Les signatures sont 64 octets aléatoires
par ligne, incompressibles ; seules 1,4 % des lignes partagent une signature.
87 % des opérations du breakdown ont `trader == txSigner` et les montants de la
ligne. Trier par mint seul ne gagne que 12 % : son intérêt est l'accès.

## Format retenu

| Choix | Effet mesuré |
| --- | --- |
| Blocs de ≤ 512 lignes triés par (mint, `_archiveLine`) ; un gros mint est découpé (≤ 8192) | blocs de 2048 seulement 1,7 % plus petits, rejetés pour la sélectivité |
| Dictionnaire de chaînes par bloc partagé entre colonnes (THP2) | adresse signer/trader/recipient stockée une fois |
| Dictionnaire **global** d'adresses : les blocs portent des id varint, `addrs.bin` = 32 o/id en accès direct | données 35,4 → 25,2 Mo sur l'heure de test (−29 %) |
| Champs d'opération égaux à la ligne remplacés par un masque `~` (réversible) | sans perte, contrôlé ligne à ligne |
| Signatures hors blocs dans `sigs.bin` (64 o/ligne, même ordre) | lecture directe, aucune décompression |
| Index SQLite : `keys` (adresse → id), `token_days` (mint, jour) → blocs + bougies, `wallet_days` (wallet, jour) → (heure, bloc, rôles) | une requête ne lit que les blocs concernés |
| Bougies 1 min par (pool, devise de cotation), volumes **exacts** (entiers à l'échelle d'entrée), OHLC en f32 indicatif | courbe sans relire les événements |

Les valeurs restent celles de THP1 : décimaux exacts, absent ≠ `null`, aucun champ
supplémentaire retiré. Ordre fournisseur uniquement ; ni ordre de chaîne ni
finalité déduits.

## Tailles totales sur 48 h (octets, mesurés)

| | THP1 (référence) | THP2 |
| --- | ---: | ---: |
| Données | 5 181 042 849 (signatures incluses) | 1 274 333 143 |
| Signatures 64 o | (dans les données) | 2 541 820 992 |
| Index (SQLite + `addrs.bin`, 1 822 451 adresses) | 84 348 928 | 292 081 248 |
| **Total** | **5 265 391 777** | **4 108 235 383** |
| **Sur disque après suppression des signatures** | — | **1 566 560 839** |

Construction : 2 551 s avec 3 workers, mémoire bornée (seaux de hachage déversés
en zstd sur disque, puis supprimés) ; aucun intermédiaire restant.

**Projection 21 jours, hypothèse linéaire (×10,5) sur ces deux jours** : environ
16,4 Go données + index, plus ~110 Mo de signatures sur la fenêtre de 2 h. Le
dictionnaire d'adresses devrait croître moins que linéairement (wallets
récurrents), mais l'activité d'autres jours n'est pas mesurée : estimation, pas
résultat sur trois semaines.

## Identités

- événement archive : (heure, `_archiveLine`) ; événement live : (heure de
  réception, `_liveLine`), numéro de message dans l'heure, unique par construction
  (repris après redémarrage au maximum déjà écrit + 1) ;
- opération : (événement, `opIndex` dans `breakdown`).

Aucune ne dépend de la signature.

## Ingestion live et raccord aux archives (`history2 live`)

Un seul processus, un seul écrivain du magasin :

- **Limite B** fixée au premier lancement (heure pleine suivante, ≥ 2 min de
  marge), conservée dans `live/handoff_ms`. Lancement réel : B = 2026-11-04 21 h UTC
  (voir incident ci-dessous).
- **Avant B, archives** : chaque heure manquante depuis la fin du magasin
  (`live/archive_from`) est téléchargée dès sa publication (≈ 2–3 min après la fin
  de l'heure, manifeste `https://replay.pumpapi.io/YYYY/MM/DD/`), taille et SHA-256
  contrôlés, même projection que l'import initial, scellée, ajoutée, puis le
  fichier source supprimé. Essai : heure 2026-11-03 23 h réimportée ainsi,
  identique à l'import initial (1 081 875 lignes, 3 002 194 lignes source, même
  SHA-256 d'archive, lignes du plus gros token identiques), `verify` réussi.
- **À partir de B, WS** `wss://stream.pumpapi.io/` (sans clé, tous les DEX,
  filtrés pump/pump-amm, champs `OMIT` retirés). Heures découpées par `timestamp`
  de l'événement, **comme les archives** (vérifié : les fichiers horaires suivent
  `timestamp`, avec un débord de 2 à 22 ms sur la limite pour 10 heures sur 48).
  Une heure est scellée 3 min après sa fin ; un événement plus tardif va dans la
  plus ancienne heure ouverte et est compté `late`.
- **Raccord** : la première heure live inclut aussi les événements des 60 s avant
  B, moins ceux déjà présents dans l'archive B−1 (clé = contenu sans signature ni
  champs de provenance). Elle n'est scellée qu'après import de l'archive B−1.
  Les comptes `handoff_window_rows` / `handoff_already_in_archive` sont écrits
  dans son `source-report.json`.
- Journal par heure `live/YYYY-MM-DD-HH.jsonl.zst`, une frame zstd par seconde
  (fsync) : un crash ne perd que la dernière seconde. Rejouable : une heure déjà
  présente n'est jamais réécrite.
- **Trous** dans la table `gaps` (début, fin, raison) : coupure, 30 s sans
  message, programme arrêté (dernière réception dans `live/last_rx`). Un trou n'est
  jamais une période sans trades. Doublons exacts sur 2 min écartés et comptés.
- Signatures complètes supprimées 2 h après la fin de l'heure.
- Verrou système (`flock`) sur `live/run.lock` : un seul ingesteur par magasin,
  libéré automatiquement si le processus meurt.

Mesures réelles du 4 novembre : 80 092 messages en 90 s, 27 827 retenus
(≈ 1,1 M/h), 0 doublon ; délai `timestamp` → réception 16 ms en médiane, 57 ms au
p99. Le niveau de confirmation du flux n'est pas documenté par PumpAPI ni certifié
ici. Heure live scellée en 4,1 s, `verify` réussi ; trou de 10,4 s enregistré
après un arrêt volontaire.

**Contrôle WS ↔ archive (heure 2026-11-04 21 h, première heure live).**
`history2 compare-archive data/thp2 2026-11-04-21 WORK` télécharge l'archive
officielle de la même heure et compare événement par événement (contenu hors
signature et champs de provenance) : **1 064 958 événements identiques, 0
manquant côté live, 0 en trop**. Raccord à 21 h : 20 181 événements dans la
minute précédente, 20 179 déjà dans l'archive 20 h, 2 conservés (débord de la
limite). Sur cette heure, le flux live est donc complet par rapport à
l'archive ; ce n'est pas une preuve pour les heures futures (coupures,
surcharge), d'où la table `gaps` et la possibilité de refaire ce contrôle.

**Incident du 4 novembre, corrigé.** Première limite à 19 h : l'écrivain
décidait du scellement d'après une liste d'heures ouvertes envoyée au démarrage
et jamais rafraîchie ; il a scellé l'heure 19 à 19 h 44 et l'heure 20 à 20 h 00,
puis le flux écrivait dans un journal supprimé (données perdues). Le raccord
lui-même était correct (22 530 événements de la fenêtre, tous déjà dans l'archive
18 h). Correctif : scellement uniquement selon l'horloge (fin + 3 min 30). Les
heures 19 et 20 ont été retirées (`remove-hours`) et réimportées depuis les
archives (19 h : 1 076 991 événements contre 778 217 en live tronqué) ; la limite
a été reportée à 21 h. Verrou fichier remplacé par `flock` (un verrou orphelin
aurait bloqué le redémarrage automatique).

**Production (depuis le 4 novembre 22 h 45 UTC) : VPS Contabo.** Magasin
`/home/zyrk/token-history-data/thp2`, binaire `/home/zyrk/bin/history2` compilé sur
place depuis `git archive` (`~/token-history-src`), unité utilisateur persistante
`~/.config/systemd/user/history-live.service` (`Restart=always`, démarrage au boot
grâce au linger). Suivi : `journalctl --user -u history-live -f` sur le VPS.
Bascule depuis la machine locale : 20,8 s d'arrêt, enregistré comme trou et réparé
par l'archive de l'heure 22 h.

Maintenance faite par l'écrivain à chaque passage :
- **Réparation des trous** : toute heure touchée par un trou live est remplacée
  par son archive une fois scellée et publiée (`live/repair_requests`,
  `live/repaired`), et le trou est retiré de `gaps`.
- **Rétention glissante de 30 jours** (`live/retention_days`), par jour UTC entier.
  Les adresses des tokens sortis de la fenêtre (mint et pools) quittent la table
  de recherche ; leurs 32 octets restent dans `addrs.bin` (identifiants = positions).
  Les wallets restent. Essai sur copie : 1 jour purgé en 97 s, 100 448 adresses
  de tokens retirées, redémarrage et requêtes corrects.

## Attribution wallet

- Achat = opération `breakdown` d'action `buy` dont `trader` est le wallet, y
  compris dans une ligne nette `sell` ou une ligne `create`/`createPool`/`migrate`.
- `txSigner` a un rôle séparé (`--role signer`) : routeur/payeur, pas l'acteur.
  Sur l'heure 2026-11-03 12 h, 78 147 opérations sur 616 227 ont trader ≠ signer.
- Non attribuables, comptés et non devinés : opération sans `trader` (0 sur 48 h),
  `create` sans breakdown avec `initialBuy` ≠ 0 (0 sur 48 h).
- La devise de cotation est `quoteMint` de la ligne, aucune conversion.
  `quoteDecimals: null` signifie « absent de la source », pas 9 supposé.
- Pagination : `--limit` (≤ 100 000) et `--after CURSOR` (`heure:bloc:ligne:op`),
  ordre (heure, bloc, ligne, opération) ; `next_cursor` seulement si tronqué.

## Latences (48 h, binaire release, cache disque chaud, 3 exécutions)

| Requête | Cas | THP1 | THP2 |
| --- | --- | ---: | ---: |
| Trades | plus gros token, 297 179 lignes | 652 s | 6,7–7,5 s |
| Trades | token moyen, 28 844 lignes | — | 0,69–0,77 s |
| Trades | token médian, 9 lignes | 1,9 s | 0,038–0,042 s |
| Courbe 1 min | gros, 2 991 bougies | — | 25–33 ms |
| Courbe 1 min | 57 / 6 bougies | — | 1 ms / 0,5 ms |
| Achats wallet | wallet ponctuel, 1 achat | — | 0,13–0,14 s |
| Achats wallet | wallet le plus actif, page de 1000 | — | 2,9–3,7 s |
| Achats wallet | même wallet, 100 000 achats | — | 336 s (12 005 blocs) |

Les sorties THP2 du gros et du petit token sont identiques à THP1 (`cmp` après
tri canonique). Limite connue : un bot très actif touche des milliers de blocs ;
chaque bloc est entièrement décodé (~55 µs/ligne). Une page reste de l'ordre de
3 s ; l'historique complet d'un tel wallet ne l'est pas. Un décodage par colonne
ou des faits d'achat dans l'index wallet (coût estimé ~0,6 Go par 48 h) seraient
les pistes suivantes, non implémentées.

## Vérification

- Construction : chaque bloc redécodé et comparé ligne à ligne à la source THP1,
  puis multiset (`_archiveLine`, SHA-256) de chaque heure identique à la source,
  pour les **48 heures**.
- `history2 verify` complet avec la source : journée du **2 novembre entière**
  réussie (lignes, unicité de l'identité, couverture exacte de l'index token,
  postings wallet et bougies recalculés). Arrêté ensuite pour supprimer THP1 ;
  le 3 novembre n'a que le contrôle de construction, même code.
- Sans source, `verify OUT` contrôle les index et le nombre de lignes par heure
  contre `source-report.json` ; utilisé sur les heures live scellées.

## Reproduire

```sh
cargo build --release --manifest-path token-history/Cargo.toml --bin history2
B=token-history/target/release/history2 S=token-history/data/thp2
$B live   $S                      # ingestion WS continue (Ctrl-C pour arrêter)
$B top    $S --limit 10
$B token  $S MINT [--since-ms T --until-ms T --limit N]
$B curve  $S MINT --bucket-secs 60
$B wallet $S WALLET [--role buy|sell|signer] [--limit N] [--after CURSOR]
$B verify $S [THP1_DATASET]
$B drop-sigs $S [--keep-hours 2]  # fait automatiquement par live
```

`build THP1_DATASET NEW_OUT` reste disponible pour un nouvel import d'archives
(non reprenable : répertoire neuf). Les règles de domaine et le codec ne
dépendent pas de PumpAPI ; un autre fournisseur pourra produire les mêmes lignes.
