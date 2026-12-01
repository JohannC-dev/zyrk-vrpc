# Ordre réel on-chain des trades (`order.t2`)

Branche `feat/thp2-block-order`, sur `feat/thp2-storage-v2` (PR #37).
Mesures du 10 novembre 2026, détail et fichiers bruts dans
[audits/order](../audits/order/README.md). Aucun déploiement.

## Mode par défaut : finalité seule (décision du 10 novembre)

L'ordre entre tokens différents d'un même slot n'est plus nécessaire : le
client suit chaque token à part et réagit ~1 s après, et l'ordre du
fournisseur **à l'intérieur d'un token** est exact (0 inversion sur 226 054
paires, ci-dessous). Seul reste utile, en direct et en historique, le repérage
des **trades fantômes** : des lignes publiées par PumpAPI depuis un slot que la
chaîne finalisée a sauté (140 lignes sur 5 h, `notFinalized`).

`thp2-order` tourne donc par défaut en mode **finalité** ([`finality`](../src/order/finality.rs)) :

- il demande à des RPC publics gratuits, sans clé, `getBlocks(début, fin)` :
  la liste des slots qui ont un bloc finalisé (jusqu'à 500 000 slots par
  requête). PublicNode répond une heure entière en une requête (0,15 s pour
  200 000 slots) ; le RPC public de Solana, seul à avoir les blocs plus
  vieux, met ≈ 8 s pour 1 000 slots et n'arrive pas au bout de 9 000 : la
  taille demandée à chaque RPC est divisée par 4 à chaque délai dépassé
  (jusqu'à 1 000 slots). Mesuré : ≈ 1 min par vieille heure, donc ≈ 10 à 12 h
  pour 30 jours, quelques secondes par heure récente ;
- URL dans `ORDER_RPC_URLS` (séparées par des virgules), par défaut
  PublicNode puis le RPC public de Solana. PublicNode n'a que quelques jours
  de blocs (« cleaned up » pour les plus vieux) : la bascule au RPC suivant
  est automatique. Pause de 250 ms entre deux requêtes
  (`ORDER_RPC_INTERVAL_MS`) ; surcharge ou erreur → RPC suivant ; un tour
  complet sans réponse → attente croissante (5 s, 10 s … 60 s), abandon de
  l'heure après 15 min (reprise à la passe suivante) ;
- un slot n'est déclaré sans bloc que si `getSlot` (finalisé) dépasse la fin
  de la plage de 75 slots (~30 s de marge après les ~13 s de finalisation).
  Une réponse incomplète est refusée (RPC suivant) : trop creuse (moins de
  la moitié des slots d'une plage d'au moins 64 slots), ou plus de 64 slots
  de suite sans bloc au début, à la fin ou au milieu (nœud en retard derrière
  un équilibreur, bord de l'historique de PublicNode, trou). Un leader tient
  4 slots : un leader absent laisse 4 slots vides, deux de suite 8 ; 64 slots,
  c'est 16 leaders d'affilée (~26 s sans bloc), seule une chaîne arrêtée fait
  ça. Chaque plage est élargie de 32 slots de chaque côté (même une plage d'un
  slot est contrôlée), et un RPC dont `getFirstAvailableBlock` est après la
  plage n'est pas interrogé. Enfin, une heure où plus de 1 % des lignes (et
  plus de 200) seraient `notFinalized` n'est pas écrite (mesuré : 74 au plus
  par heure) : elle est refaite à la passe suivante, en commençant par un
  autre RPC. Les journaux ne donnent que l'hôte des URL ;
- résultat dans le même `order.t2` : chaque ligne d'un slot finalisé a
  `unknownNotCovered` (pas d'index de transaction), les autres
  `notFinalized` ; pas d'heures de bloc ; `mode: "finality"` dans les
  statistiques du fichier. Les lecteurs n'ont rien de nouveau à comprendre :
  `withOrder: true` donne l'ordre du fournisseur avec `orderFallback`, et
  les trades fantômes sont marqués.

**L'ordre complet de la chaîne (SQD) devient optionnel** : `ORDER_SOURCE=sqd`
(ou `--source sqd`). Dans ce mode, les heures qui n'ont que la finalité sont
refaites avec l'ordre complet. Tout le reste de ce document décrit ce mode
optionnel. La réception de nos propres shreds (`feat/order-own-shreds`) est
en pause, gardée pour plus tard.

Vérifié le 10 novembre sur 5 heures copiées des données locales
(2026-11-06 16 h, 2026-11-07 11 h, 13 h, 14 h, 15 h ; 4,8 millions de lignes),
ligne par ligne contre les `order.t2` de SQD : **exactement les mêmes 140
lignes `notFinalized`** (74 à 13 h, 66 à 14 h, 0 ailleurs), 48 requêtes en
tout.

## Le problème, mesuré

PumpAPI donne le slot de chaque ligne, mais ni l'index de la transaction dans
le bloc, ni l'ordre dans la transaction, ni l'heure du bloc (son `timestamp`
est une heure de réception). Sur l'heure 2026-11-07 12 h (780 415 lignes,
16 824 blocs), comparé à l'ordre réel :

| Mesure | Valeur |
| --- | ---: |
| Paires de lignes voisines d'un même slot, ordre fournisseur contre ordre réel | 751 842 |
| … dont inversées | **187 407 (24,9 %)** |
| Slots avec au moins une inversion | 16 808 sur 16 824 |
| Paires voisines d'un même slot **et d'un même pool** | 226 054 |
| … dont inversées | **0** |

L'ordre du fournisseur est donc juste à l'intérieur d'un pool, faux entre
pools. Qui a acheté en premier sur deux tokens, les bundles, le rang d'un bot
dans son slot : impossible sans l'ordre réel. Le rejeu d'un seul pool n'en
souffrait pas sur cette heure (à revérifier sur d'autres heures).

## Sources évaluées

Volume : ~17 000 blocs par heure (slots de ~0,21 s), ~12 millions par mois ;
~900 000 lignes PumpAPI par heure.

| Source | Coût par mois à ce volume | Latence | Historique | Risques |
| --- | --- | --- | --- | --- |
| **SQD Portal public** (retenu) | **0 €** | bloc finalisé disponible ~2,5 s après l'heure du bloc (p90 4 s) | depuis la genèse | gratuit sans engagement ; limite 20 req/10 s ; réponses « overloaded » (529) fréquentes, réessayées ; 0,5 à 1 Go téléchargé par heure de données |
| SQD Portal payant (Starter) | ~99 $ | idem | idem | plus de débit pour le rattrapage, clé requise |
| RPC `getBlock` complet (Helius, QuickNode…) | 1 crédit/bloc chez Helius : ~60 $ (Developer 49 $ + 2 M crédits) | secondes | selon fournisseur | ~2,6 Mo par bloc : ~30 To/mois à télécharger, irréaliste |
| RPC `getBlock` signatures seules | même nombre d'appels | secondes | selon fournisseur | ne donne que l'index : suffit quand la ligne a sa signature (direct, 2 h de `sigs.bin`), pas pour le rattrapage |
| RPC public `api.mainnet-beta` | 0 € | secondes | quelques jours | limité par IP ; utilisé ici pour **vérifier** SQD |
| Yellowstone gRPC (Shyft 199 $, Chainstack 98 $, QuickNode 499 $, Triton ~0,08 $/Go, Helius LaserStream ≥ 499 $) | 98 à 500 $ | < 1 s | ~150 slots de rejeu | direct seulement ; rattrapage ailleurs |
| Jito ShredStream | gratuit/sur demande | le plus bas | aucun | shreds bruts à reconstruire ; pas d'exécution (pas d'événements) |
| Nœud RPC à nous | ≥ 1 000 $ (≥ 512 Go de RAM, disques NVMe) | < 1 s | à constituer | trop lourd pour ce besoin |
| PumpAPI | — | — | — | aucun index dans le flux ni les archives (audit du 4 novembre, 24 h relues ici) |
| Bitquery | dès 49 $, archive Solana 210–350 $ | secondes | 30 jours ou add-on | quotas de points |
| Old Faithful (Triton) | 0 € | fichier d'une époque (~2 jours) 10–20 h après sa fin | depuis la genèse | des centaines de Go par époque ; secours pour un rattrapage lointain |

**Choix : SQD Portal public.** Gratuit, il filtre côté serveur (seuls les
événements Anchor de Pump.fun et PumpSwap et leurs transactions arrivent),
couvre tout l'historique et donne l'index de transaction, l'adresse
d'instruction, la signature, le payeur et l'heure du bloc. Vérifié contre le
RPC public Solana : 40 slots tirés au hasard, 1 844 transactions, **même
index et même signature pour toutes**, même heure de bloc.

Si le portail public devient insuffisant (surcharge, quotas), deux secours
sans changer le reste : la formule payante de SQD (clé à fournir) ou un RPC
`getBlock` (l'interface `BlockSource` les accueille ; non écrit).

## Appariement

`src/order.rs`, `match_slot`. Pour chaque slot, les lignes PumpAPI sont
jointes aux événements du bloc :

1. **par signature** quand la ligne l'a encore (direct, `sigs.bin` pendant
   2 h) : la transaction est connue, exacte ;
2. sinon **par contenu** : même slot, même pool (le mint sur Pump.fun), même
   sens, même trader et **même montant brut de token** pour chaque achat ou
   vente de la ligne, tous dans la même transaction, chaque événement pris une
   seule fois. Le montant de quote, le payeur de la transaction (= `txSigner`)
   puis l'ordre d'arrivée départagent. Les pools PumpSwap dont la base est le
   SOL sont lus dans les deux sens ;
3. lignes sans achat/vente : création, migration, création de pool, ajout et
   retrait de liquidité, distributions de frais, jointes à leur événement ;
4. **frais créateur sans mint** (`distributeFees`, `type: "creator"`,
   `mint: null`, un seul destinataire) : joints à l'événement
   `CollectCreatorFeeEvent` (Pump.fun) ou `CollectCoinCreatorFeeEvent`
   (PumpSwap) du même slot dont le créateur est le destinataire, de préférence
   celui dont le montant brut est le montant publié (décimales du mint de
   frais inconnues : le montant écrit, mis à l'échelle de 0 à 18 décimales,
   doit donner le montant brut). Sans montant égal, le seul candidat est pris
   avec `AMOUNT_DIFFERS`. Le `pool` de ces lignes ne nomme pas toujours le
   programme qui a payé (des lignes `pump-amm` viennent de Pump.fun) : les
   deux événements sont lus ensemble. Le mint reste inconnu : ni la ligne ni
   l'événement ne le nomment (le coffre est par créateur, pour tous ses
   tokens) ; les lectures marquent ces lignes `feeWithoutToken`
   ([FUNCTIONS.md](FUNCTIONS.md)).

Jamais d'ordre deviné : une ligne sans correspondance garde son slot, sans
index, avec la raison. Indicateurs par ligne (`flags`) : `KNOWN`,
`BY_SIGNATURE`, `NOT_FINALIZED` (voir plus bas), `AMBIGUOUS` (une ligne identique — même slot, pool, trader,
montants — est dans une autre transaction du slot : laquelle est laquelle
n'est pas sûr), `AMOUNT_DIFFERS`, et pour un ordre inconnu
`UNKNOWN_NO_MATCH`, `UNKNOWN_NOT_COVERED`, `UNKNOWN_NO_KEY`.

**Trades fantômes.** Le portail livre tous les blocs finalisés d'une plage,
chacun relié au précédent par son hash. Un slot de la plage sans bloc n'a donc
pas été finalisé (slot sauté ou fork abandonné). Sur l'heure 13 h, 74 lignes
PumpAPI viennent des slots 466536017 et 466536018, que le RPC public déclare
sautés (`getBlocks` passe de 466536016 à 466536020) : PumpAPI a publié des
trades qui n'ont jamais eu lieu. Ces lignes ont `NOT_FINALIZED` ; un backtest
doit les écarter.

**Transactions ré-atterries, lignes réparées depuis la chaîne.** Après un slot
sauté `S`, les transactions du fork abandonné atterrissent souvent pour de bon
dans un slot réel suivant (`S+1` à ~`S+300`). PumpAPI ne les envoie jamais une
seconde fois : ses lignes restent à `S` (`NOT_FINALIZED`) et le trade réel
manque. De même, le redémarrage du fournisseur du 21 novembre ~14:44:57 UTC a
avalé le premier trade de chaque mint froid (cassure de la chaîne de réserve
virtuelle de la courbe entre deux lignes du pool). `history2 chain-backfill`
retrouve ces transactions sur la chaîne :

- ré-atterrie : `getTransaction` de la signature de chaque ligne fantôme donne
  le slot où elle a atterri (rien : elle a expiré) ;
- cassure : `getSignaturesForAddress(pool, before, until)` entre les deux lignes
  du pool, moins les signatures que l'archive a déjà ;

puis décode ses événements Pump.fun / PumpSwap et construit les lignes au
format exact de PumpAPI : champs statiques copiés de la ligne fantôme (ou de la
ligne voisine du pool), slot, `txIndex` (rang dans `getBlock`), horodatage
(ligne la plus proche du même bloc par `txIndex`, sinon heure médiane du bloc),
montants selon l'époque (`serve::amounts`), `breakdown`, réserves et prix
calculés depuis l'événement, et le marqueur **`"_repairedFrom": "chain"`**.
Un troisième cas, le bloc entier jamais envoyé par PumpAPI (`missedBlock`),
est relu par `getBlock`. Le travail se fait en deux temps : d'abord la
recherche sur la chaîne, candidat par candidat (journalisée, reprise après
coupure ; une recherche inachevée n'est pas marquée faite), puis la
construction des lignes sur l'archive de l'heure du bloc, lue une seule fois
(elle sert aussi à écarter ce que PumpAPI a finalement envoyé et à reprendre
réglages du pool, prix du quote et cours SOL/USD au moment du trade), et une
seule demande de rescellement par heure, à la fin. `history2 chain-candidates
--census gaps.csv --summary summary.json` convertit le recensement en
candidats (les `sign_flip`, ligne de mauvais sens sans trade manquant, et les
`reorder` sont ignorés). L'outil tourne sous l'utilisateur du collecteur
(uid 10001, il le vérifie : il écrit des fichiers que le collecteur réécrit
et supprime), garde son travail dans `live/chain-backfill` (jamais sous
`tmp/`, vidé par le collecteur) et ses copies d'archives dans
`live/archive-cache` (5 Go par défaut, balayées après 3 jours). Une heure
rescellée perd son `order.t2` jusqu'au passage suivant de `order-hours
--loop`, qui reprend à chaque tour toutes les heures sans ordre à jour.
Ces lignes vont dans `live/relanded/<heure>.jsonl`, lu par **chaque** import
d'archive de l'heure après ses lignes (`_archiveLine` = nombre de lignes de
l'archive + 1, + 2, …) ; l'heure est rescellée (`live/repair_requests`, ligne
`<heure> chain:<sha8>`), ce qui refait blocs, courbes, `order.t2`, `tx.t2`,
fichiers dérivés. La ligne fantôme d'une transaction ré-atterrie (même
signature et pool, autre slot) n'est pas rescellée : seule reste la ligne
réparée, la vraie, à son slot, ordonnée comme les autres par
`order-hours`. Dans l'ordre du fournisseur (sans `order.t2`), elle vient après
les autres lignes de son token dans l'heure.

**Fantôme et copie tous deux envoyés par PumpAPI.** Parfois PumpAPI envoie
quand même la copie ré-atterrie (exemple : 2026-11-18 17 h, mint
`5BaYm2U9…pump`, slot sauté 471021833, copie au slot 471021913, 17 s plus
tard). Les deux lignes sont gardées telles que PumpAPI les a envoyées : le
scellement ne choisit pas entre elles (sur un fork, le bloc abandonné peut
être le plus tardif, construit sur un parent plus ancien : « le plus grand
slot gagne » garderait parfois le fantôme). C'est `order-hours` qui tranche
avec la chaîne finalisée : la ligne du slot sans bloc finalisé est marquée
`NOT_FINALIZED`, la vraie est ordonnée normalement. `tx.id` regroupe par
`(signature, slot)` : chacune a son propre `tx.id`, la vraie ne prend jamais
celui du fantôme. Les heures déjà scellées gardent leur `tx.t2` jusqu'au
prochain rescellement (ou `names-from-archives --force --hours <heures>`).
`chain-backfill` accepte aussi une transaction ré-atterrie à un slot
**antérieur** au slot sauté (même fork), dans la même fenêtre de 1 000
slots ; une ligne que PumpAPI a envoyée au slot d'atterrissage n'est pas
ajoutée deux fois.

Validation (28 novembre, trades que PumpAPI a envoyés, reconstruits depuis la
chaîne sur la ligne précédente du pool) : 288 lignes du 27 novembre 10 h et
144 du 20 novembre 10 h (ancienne règle de montants) : tous les champs de
montants, réserves, `breakdown`, signataire, slot, `txIndex` et `price` sont
identiques (100 %, et 143/144 avant la bascule : un `burnedLiquidity` copié
qui avait changé). Restent approchés : `timestamp` (heure de réception de
PumpAPI : 0 ms d'écart médian, 39 ms au p99 avec `txIndex` ; 36 ms médian,
128 ms au p99 sans), `priceUsd` (cours SOL/USD de la ligne copiée : 2·10⁻⁶ au
p90), les prix d'un quote non SOL et `supply` / taux de frais copiés de la
ligne voisine.

PumpAPI écrit les montants en nombres JSON : au-delà de 2⁵³ unités brutes
(token à 9 décimales, centaines de millions de tokens), ses montants ont
perdu leurs derniers chiffres. Ces montants sont égaux à 2 pas de flottant
près, et seulement eux.

## Réparation automatique

`history2 chain-repair` (service `thp2-repair`, éteint tant que
`TOKEN_HISTORY_CHAIN_REPAIR` n'est pas `on`, [DEPLOY.md](DEPLOY.md)) fait le
travail de `chain-backfill` heure par heure, sans recensement préalable.
Chaque heure scellée est lue une fois, dans l'ordre, quand son `order.t2` est
écrit (ou 3 h après sa fin sans lui). Candidats :

- **rupture** : la chaîne de réserve d'un pool casse entre deux lignes, avec
  la règle des lectures (`chainBreak`, `token_history::chain_check`) : réserve
  token de la courbe Pump.fun et de PumpSwap, pools inversés avec leur règle
  de frais. Les lignes sont prises dans l'ordre de la chaîne (bloc, `txIndex`,
  ligne). La dernière ligne de chaque pool est gardée d'une heure à l'autre
  (72 h par défaut) : une rupture dont la ligne suivante n'arrive que des
  heures ou des jours plus tard devient candidate quand le pool retrade.
  Écartées comme au recensement : l'inversion de sens (la ligne a bougé la
  réserve de −2 fois son propre montant, rien ne manque), les paires
  réordonnées (deux ruptures qui s'annulent à travers une même ligne, en
  4 slots au plus), les ruptures de moins de 2·10⁻³ token (arrondis) et
  celles qui entourent une ligne fantôme du pool (la candidate ré-atterrie
  s'en charge) ;
- **ré-atterrie** : les slots des lignes `NOT_FINALIZED`, avec leurs
  signatures (sans elles, si l'heure a perdu ses signatures, les lignes
  fantômes de l'archive) ;
- **bloc manquant** : dans une rupture d'au plus 300 slots de l'heure, les
  slots sans aucune ligne qui ont un bloc finalisé (`getBlocks`, une requête
  par rupture ; 24 par heure au plus).

Les candidats vont dans `live/chain-repair/queue.jsonl` ; chaque passage
(5 min) en cherche autant que le budget de requêtes le permet
(`TOKEN_HISTORY_CHAIN_REPAIR_RPH`, 1 200 par heure par défaut), construit
les lignes trouvées dans les patchs (mêmes règles que `chain-backfill`) et
demande le rescellement d'une heure une fois son patch stable depuis
`TOKEN_HISTORY_CHAIN_REPAIR_SETTLE_MIN` minutes (120). Tout reprend après une
coupure (file, journal, état et dernières lignes des pools sous
`live/chain-repair`). Limite : une heure lue plus de 2 h après sa fin n'a plus
de signatures dans le magasin ; ses ruptures sont alors seulement comptées
(`without_signature`), pas cherchées.

### Taux mesurés

Sur 5 heures (4 754 146 lignes, détail dans l'audit) : **99,85 % des lignes
jointes, 99,9965 % des opérations achat/vente** (4 836 140 sur 4 836 309),
140 trades fantômes sur deux heures, 22 lignes sans correspondance. Détail de
l'heure 2026-11-07 12 h, par contenu (signatures déjà retirées de la copie
locale), sources SQD :

| | Valeur |
| --- | ---: |
| Lignes | 780 415 |
| Lignes jointes | 779 378 (**99,87 %**) |
| Opérations achat/vente jointes | 801 094 sur 801 096 (**99,9998 %**) |
| … dont `AMBIGUOUS` (lignes identiques) | 10 712 lignes, dont 10 646 distributions de frais |
| Sans correspondance (`NO_MATCH`) | 2 |
| Rien à joindre (`NO_KEY`) | 1 035 : distributions de frais `creator` sans mint (6 avec la jointure par créateur, voir « Limites ») |
| Trades on-chain sans ligne PumpAPI (cœur de l'heure) | 167 sur 785 413 (0,02 %) |

Par type : achats et ventes Pump.fun et PumpSwap, créations (1 224),
créations de pool (96), migrations (31), retraits (108), ajouts (4) : tous
joints sauf 2 trades. Les ambiguïtés de trades sont rares (66 lignes) : des
bots qui envoient deux fois exactement le même trade dans le même slot.

## Stockage

`order/<heure>/order.t2`, un fichier par heure, dans le seul sous-dossier
que `order-hours` écrit (le reste du magasin peut lui être monté en lecture
seule) ; un ancien `hours/<heure>/order.t2` est encore lu s'il est seul :

```text
order.t2 = trames zstd de 4 096 lignes | heures des blocs | statistiques | table | pied
trame    : indicateurs de chaque ligne ; pour les lignes jointes, index de
           transaction en 3 plans d'octets, nombre de rangs, rangs (varint)
heures   : plages de slots couvertes, (slot, heure du bloc) en écarts
pied     : révision, lignes, taille des trames, positions, magique THPORD1
```

- **Indexé par numéro de ligne** de l'heure (`row_start` du bloc + position),
  comme `sigs.bin`. Le redécoupage d'`upgrade-hours` (PR #37) et la
  recompression ne changent ni les lignes ni leur numéro : le fichier reste
  valable (test `the_order_survives_the_re_cut_of_upgrade_hours`). Aucune
  réécriture des blocs, ni maintenant ni plus tard.
- Lié aux lignes par `order_revision = SHA-256("order1:" nom:lignes:reçu)` :
  une réparation ou un nouveau scellement le rend périmé (ignoré) ; le
  scellement supprime d'ailleurs le fichier de l'heure qu'il réécrit.
- Trames zstd 19 avec somme de contrôle : un fichier abîmé donne une erreur,
  jamais un faux ordre (testé).
- **Coût mesuré : 5 748 903 octets pour 4 754 146 lignes (5 heures), 1,21
  octet par ligne.** Moyenne locale 902 000 lignes par heure : ~1,1 Mo par
  heure ; au débit de la prod, **~0,7 Go à 30 jours, ~1,4 Go à 60 jours**
  (projection linéaire ; 1 261 083 octets mesurés pour l'heure 2026-11-07
  15 h, 1 027 916 lignes, frais créateur joints compris).
- La signature n'est pas gardée (64 octets par ligne, ~37 Go à 30 jours, ~74 Go
  à 60) :
  `(slot, txIndex)` désigne la transaction de façon unique, la signature se
  retrouve avec un `getBlock` de ce slot.
- Les lignes restent rangées comme aujourd'hui (par token, ordre fournisseur).
  Les ranger dans l'ordre réel imposerait de tout réécrire (`sigs.bin`,
  `wallets.t2`, positions) pour un gain nul : les lecteurs trient une heure en
  mémoire.

## Lecture

funrun, `ctx.data.walletTrades` / `tokenTrades` avec `withOrder: true`
([FUNCTIONS.md](FUNCTIONS.md)) : colonnes `order.txIndex`, `order.eventIndex`,
`order.blockTimeMs`, `order.flags`, et chaque lot trié par `(slot, txIndex,
eventIndex)`. 15 octets par trade envoyés en plus, seulement sur demande.
`eventIndex` est le rang de l'événement du trade parmi les événements
Pump.fun/PumpSwap de la transaction, dans l'ordre d'exécution : il ordonne les
trades d'une même transaction (routeur, achat puis vente).

L'API HTTP (`src/serve`) donne les mêmes champs dans l'objet `order` de chaque
opération (`txIndex`, `eventIndex`, `blockTimeMs`, `flags`), et trie dans
l'ordre on-chain avec `order=chain` ([API.md](API.md#ordre-on-chain)).

## Direct

- La publication en direct (WebSocket, abonnements funrun) ne change pas :
  **aucune latence ajoutée**. L'ordre n'est pas nécessaire pour réagir à un
  trade 1 s après lui.
- `history2 order-hours /data/thp2 --loop 60` ordonne chaque heure scellée, la
  plus récente d'abord, puis rattrape les anciennes. Pendant les 2 h où
  `sigs.bin` existe, la jointure se fait par signature (exacte).
- L'ordre d'une heure est disponible **~5 min après son scellement**
  (mesure : 300 s pour une heure avec 3 connexions, téléchargement, lecture et
  calcul compris ; 10 min avec une seule ; plus si le portail est surchargé). L'heure ouverte a `UNKNOWN_NOT_COVERED`.
- Pour avoir l'ordre en quelques secondes, il faudrait suivre le portail en
  continu (SQD finalisé ~2,5 s) et joindre par signature au fil de l'eau, ou
  un flux Yellowstone gRPC (98 à 500 $ par mois). Non fait : rien ne le
  demande aujourd'hui.

## Rattrapage

`history2 order-hours /data/thp2` (sans `--loop`) traite toutes les heures
sans `order.t2` courant, de la plus récente à la plus ancienne
(`--oldest-first`, `--hours`, `--max-hours`, `--force`). Il ne lit que
l'index et les blocs ; il n'écrit que `order.t2` (nom temporaire, synchronisé,
renommé, puis vérifié contre la ligne `hours`). Une seule instance à la fois
(`order/order-hours.lock`). Une heure en erreur est journalisée et la passe
continue.

Durée : 5 à 10 min par heure de données sur le portail public avec une seule
connexion ; `--fetchers N` (3 par défaut) découpe chaque heure en parts
récupérées en parallèle, vérifiées bout à bout (hash du bloc précédent) :
**300 s par heure mesurées avec 3 connexions** (heure 2026-11-07 11 h), contre
~600 s avec une seule (archives : 333 s, 2026-11-06 22 h ; 358 s pour
2026-11-07 15 h le 10 novembre). La rétention de la prod est de 30 jours (60
au plus) : le rattrapage de la bascule couvre ses ~720 heures, **~2,5 à
3 jours** à 3 connexions ; 60 jours : ~5 à 6 jours. Mémoire mesurée : ~400 Mo. Téléchargement : 0,86 à 1,04 Go par heure
de données mesurés le 10 novembre (480 Mo sur une heure plus calme) : ≈ 720 Go
pour les 30 jours de la bascule.

**Téléchargements allégés (10 novembre, branche `feat/usage-batch-and-sqd-lite`)** :
le client demande `Accept-Encoding: zstd` (le portail ignore gzip et répondait
en clair) et ne demande les signatures que si une ligne de l'heure a encore
la sienne (direct, `sigs.bin`) ; un rattrapage n'en demande donc pas. Après un
refus (429, 503, 529…), l'attente suit le `Retry-After` du portail (5 s sans
indication, entre 1 et 60 s). Les lignes de l'heure suivante sont lues sur
disque pendant le téléchargement de l'heure en cours. Toujours 3 connexions.
Mesuré sur l'heure 2026-11-07 14 h (953 539 lignes), ancien puis nouveau
client, l'un après l'autre :

| | Ancien | Nouveau |
| --- | ---: | ---: |
| Octets reçus | 966 Mo (en clair) | **479 Mo** (zstd, −50 %) |
| Décodé | 966 Mo | 840 Mo |
| Téléchargement | 364 s | 340 s |
| Refus 529 (10 s d'attente chacun) | 15 | 16 |
| `order.t2` | 1 125 521 octets | **identique octet pour octet** |

La durée dépend surtout des refus du portail ; la branche de recherche avait
mesuré 318 → 268 s. Compter ~270 à 340 s et ~0,5 Go par heure de données :
≈ 360 Go et ~2,2 à 2,8 jours pour 30 jours.

## Bascule en prod

Indépendante de la PR #37 : `order.t2` n'est lié ni à la découpe des blocs ni
à `wallets.t2`.

1. Déployer l'image de cette branche après la PR #37 (ou avec elle). Rien ne
   change tant qu'aucune fonction ne demande `withOrder`.
2. Le compose `rust` (`deploy/rust.compose.yml`) contient le service
   `thp2-order`, à côté de `thp2-live`, même image et même volume :
   `nice -n 10 history2 order-hours /data/thp2 --loop 60`, `mem_limit: 1g`,
   `cpus: 1.0`. **Réinstaller d'abord le script de vérification sur l'hôte**
   ([DEPLOY.md](DEPLOY.md#ordre-on-chain-ordert2)).

   Il ordonne d'abord les heures récentes, puis rattrape les 30 jours
   (~2,5 jours de fond). Sortie réseau vers `portal.sqd.dev` requise.
3. Suivre ses journaux : une ligne JSON par heure (`known`, `no_match`,
   `chain_trades_unmatched`, octets).
4. `upgrade-hours` (PR #37) peut tourner avant, pendant ou après : aucun
   conflit de fichier, et l'ordre déjà calculé reste valable.

## Fusion avec la PR #37

Essai le 10 novembre : le travail en cours de la PR #37 (colonnes `market`,
`withMarket`/`withEvents`) appliqué sur cette branche donne 33 conflits dans
14 fichiers, **tous des ajouts voisins** (champs de `ReadRequest`,
`HourBatch`, `Entry`, `Scan`, colonnes JS, types du SDK, docs) : on garde les
deux côtés. Les deux groupes de colonnes sont optionnels et séparés
(`market`, `order`). Positions de `N.read` : 8 et 9 pour la PR #37, 10 pour
`withOrder`.

Un point de fond : `CHAIN_BREAK` (la réserve d'un trade suit-elle celle du
trade précédent du pool) se calcule dans l'ordre des entrées du lot. Avec
`withOrder`, trier **avant** ce contrôle le fait porter sur l'ordre réel. Sur
les heures mesurées, l'ordre dans un pool était déjà juste, donc le taux
d'enchaînement ne change pas (58 %) : la cause de ces ruptures est ailleurs.
Elle est trouvée (`research/pumpswap-chain`, 2026-11-13) : les frais pris en
tokens des pools inversés (lignes à plusieurs opérations, ventes des deux
instructions, buyback gardé) et, côté SOL, les frais que `quoteInPool`
ignore. `chainBreak` (réserve token seulement) passe de 5,21 % à 0,095 % des
lignes vérifiées sur 24 heures ; la réserve SOL a son propre contrôle,
`QUOTE_CHAIN_BREAK` (0,19 % des lignes des pools normaux). L'ordre n'y est
pour rien : ordre fournisseur et ordre de la chaîne donnent les mêmes
chiffres à 2 paires près sur 6 heures.

## Limites et suite

- Le portail public est gratuit sans garantie : surcharges fréquentes
  (réessayées), et il peut changer ses conditions. Secours : SQD payant ou RPC.
- Les frais créateur sans mint sont joints à leur transaction (mesure du
  10 novembre, **100 %** : 1 029 sur 1 029 lignes à 12 h, 1 288 sur 1 288 à
  13 h, toutes avec un montant égal ; `order.t2` +1,5 Ko par heure) ; il
  reste 6 lignes `NO_KEY` par heure (5 frais `social`, 1 frais créateur à
  deux destinataires). Leur token reste inconnu (voir plus haut). Le format
  d'`order.t2` ne change pas : les fichiers déjà calculés restent lisibles et
  justes (ces lignes y ont `UNKNOWN_NO_KEY`) ; `order-hours --force`
  les recalcule.
- Deux heures consécutives se chevauchent de quelques slots (le fournisseur
  range une ligne à sa réception) : `compareChainOrder` trie à travers les
  lots.
- Les événements de SQD portent aussi les réserves exactes du pool et le
  détail des frais à chaque trade (demandes 1 et 2) : ils ne sont pas gardés
  ici, mais la même passe pourrait les écrire.
- 167 trades on-chain par heure n'ont pas de ligne PumpAPI : on pourrait les
  ajouter depuis la même source (non fait).
