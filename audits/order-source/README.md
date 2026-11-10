# Source durable de l'ordre on-chain, 10 novembre 2026

Branche `research/order-source` (sur `feat/thp2-storage-v2`). Recherche et
prototype : rien de déployé, prod seulement lue, aucun compte créé, rien
payé. Contexte : [docs/ORDER.md](../../docs/ORDER.md) (source actuelle : le
portail public SQD).

## Ce qui a changé sur Solana (mesuré)

- **Plus aucun vote dans les blocs** (Alpenglow) : un bloc a ~400 à 550
  transactions, dont **~64 % touchent Pump** et ~60 % échouent (bloc
  467797800 : 535 transactions, 340 Pump, 323 échouées).
- **Slots de ~0,21 s** : ~4,7 blocs par seconde, ~408 000 par jour,
  **~12,2 M par mois** (et non 216 000 par jour).
- Un bloc est **définitif ~0,35 s après son apparition** : la finalité ne
  coûte plus de délai.
- Les transactions v1 existent : demander `maxSupportedTransactionVersion: 1`.

## L'idée retenue : l'ordre par signature

En direct, chaque ligne PumpAPI a sa signature et son slot (`block`). Il
suffit de la **liste ordonnée des signatures de son bloc** pour connaître sa
place exacte. `getBlock` avec `transactionDetails: "signatures"` la donne
(~30 à 40 Ko par bloc), avec l'heure du bloc, son hash et son parent. Les
montants restent ceux de PumpAPI.

### Mesures

| Mesure | Résultat |
| --- | --- |
| RPC face à SQD (8 blocs, `sqd_vs_rpc.py`) | 3 264 transactions Pump : **même index, même signature** ; même heure de bloc 8/8 |
| Direct, 3 min (`live_probe.py`, `live-2026-11-10.json`) | 50 289 lignes Pump PumpAPI, **100 % trouvées** dans le bloc définitif de leur slot |
| Délai : place connue après l'arrivée de la ligne | p50 **0,75 s**, p90 1,08 s, p99 1,64 s, max 2,39 s |
| Transactions échouées publiées par PumpAPI | **0** sur 1 024 tirées au hasard (`getSignatureStatuses`) |
| Slots jamais finalisés pendant l'essai | 0 (les 74 lignes fantômes du 7 novembre restent possibles : `getBlocks` les voit) |
| Octets par bloc | 29 à 39 Ko (gzip n'aide pas : signatures en base58) |
| Client Rust (`examples/order_rpc_blocks.rs`), 400 slots récents | 396 blocs liés, 4 sautés, 18 blocs/s avec 4 fils sur 2 RPC gratuits |
| Lignes dans une transaction à plusieurs pools (45 s) | 268 sur 12 482 (**2,1 %**) : leur ordre *dans* la transaction reste celui de PumpAPI |

### RPC gratuits sans clé testés (`probe_eps.py`)

| Point d'accès | Blocs récents | Blocs de 30 jours | Tenue (3 min, `live_probe.py`) |
| --- | --- | --- | --- |
| `solana-rpc.publicnode.com` | oui | non (purgés) | 1 052 requêtes, **0 refus** |
| `api.mainnet-beta.solana.com`, `api.mainnet.solana.com` | oui | **oui** | ~0,5 req/s puis 429 |
| `public.rpc.solanavibestation.com` | oui | oui | ~0,5 req/s puis 429 |
| `solana-mainnet.gateway.tatum.io` | oui | oui | 429 rapides |
| `solana.api.pocket.network` | oui | non | non mesuré |
| Ankr, dRPC, thirdweb, OnFinality, Solana Tracker public | refus (clé, 400, 403 ou 429) | | |

## Sources évaluées (tarifs publics consultés le 10 novembre 2026)

### Direct

| Source | Coût/mois | Délai | Complet ? | Risques |
| --- | --- | --- | --- | --- |
| **`getBlock` signatures, Chainstack Growth** | **49 $** (20 M requêtes, 1 par bloc récent ; il en faut 12,2 M) | ~0,75 s (mesuré, RPC public) | index, heure, sauts, échouées incluses ; pas d'événements | dépend de PumpAPI pour les signatures |
| `getBlock` signatures, Helius Developer | ~60 $ (49 $ + ~2,2 M crédits à 5 $/M) | idem | idem | idem |
| `getBlock` signatures, RPC gratuits (PublicNode + publics) | 0 € | idem | idem | aucune garantie ; usage « public » |
| Récepteur de shreds à nous (réduit) | 0 € | ~0,3–0,5 s | index exact si bloc complet ; heure via le pied de bloc Alpenglow (à valider) ; finalité via `getBlocks` (1 appel/min) | 45–90 Mbit/s entrants, ports UDP à ouvrir, < 1 Go de RAM estimé (non mesuré : l'ancien `shred-probe` faisait 7–8 Go à cause de `LIVE_REPLAY_MB` = 2 Go et d'une file de 1 Go pour `state-live`), blocs incomplets observés le 2 novembre |
| Yellowstone gRPC (Chainstack 49 $ + 49 $, Subglow/Supanode/AllenHark ~99 $, Triton 0,08 $/Go, PublicNode gratuit avec jeton) | 0 à 99 $ | < 1 s | tout : index, événements, statut, ordre interne | intégration plus lourde (gRPC) ; compte requis |
| SQD Starter | 99 $ | ~2,5 s | tout | facturation pas ouverte ; 25 Go/mois puis bridé (le temps réel continuerait d'après la page) |
| Helius LaserStream | ≥ 499 $ | < 1 s | tout | prix |
| QuickNode | 30 crédits par `getBlock` | | | ~366 M crédits/mois : trop cher |
| Jito ShredStream | — | | | **fermé le 5 septembre 2026** |
| PumpAPI | — | | | aucun index (page du flux vérifiée) |

### Historique (rattrapage unique)

Avec une source directe en place, chaque nouvelle heure est ordonnée au fil
de l'eau : **après 30 jours, toute la rétention est ordonnée sans
rattrapage**. Le rattrapage ne sert qu'aux heures d'avant la bascule, dont
les lignes n'ont plus leur signature.

| Source | Coût | Volume 30 jours | Notes |
| --- | --- | --- | --- |
| **SQD public (actuel)** | 0 € | ~360 Go (zstd + champs minimaux, branche `research/order-backfill-speed`) | jointure par contenu, prouvée ; usage commercial exclu par la page de tarifs |
| Helius `getTransactionsForAddress`, mode signatures | ~7–8 M crédits : Developer 49 $ un mois | ~100 Go | donne `slot`, `transactionIndex`, `blockTime`, `err` ; 10 crédits par 1 000 ; **non testé (clé)** ; il faut retrouver la signature de chaque ligne dans les archives horaires PumpAPI (~435 Go) |
| `getBlock` signatures sur RPC d'archive (mainnet-beta, Chainstack à 2 requêtes par bloc ancien) | 0 € à ~110 $ | ~450 Go + archives PumpAPI | même jointure par signature |
| Old Faithful | 0 € | 315–358 Go par époque de 2 jours : **~5 To** | secours ultime ; lecture par plages possible |
| Portail SQD privé | ≥ 1 000 000 SQD bloqués | | exclu |
| BigQuery, Dune, Bitquery, Allium, Goldsky | | | **non vérifiés** (compte requis) |

## Prototype

- `src/order/rpc.rs` : source `getBlock` signatures, plusieurs points
  d'accès (`ORDER_RPC_URLS`, clés dans les URL, jamais en argument),
  refroidissement sur 429, `getBlocks` pour la couverture exacte, chaque bloc
  lié au précédent (slot et hash du parent), plage non finalisée refusée.
- `ChainBlock::events_known` : un bloc sans événements joint les lignes par
  **signature seule** ; le rang des opérations dans la transaction suit
  l'ordre fournisseur (juste dans un pool, non vérifié entre pools : 2,1 %
  des lignes). Une ligne sans signature reste `UNKNOWN_NO_MATCH`.
- `history2 order-hours STORE --rpc [--rpc-workers N]` : ordonne les heures
  dont les lignes ont encore leur signature (2 h de `sigs.bin`).
- Tests : décodage, jointure par signature, liens, 429, plage non finalisée.

```sh
ORDER_RPC_URLS=https://solana-rpc.publicnode.com,https://api.mainnet-beta.solana.com \
  cargo run --release --example order_rpc_blocks -- FROM TO 4
python3 -I audits/order-source/live_probe.py 180 out.json [URL,URL]
python3 -I audits/order-source/sqd_vs_rpc.py https://api.mainnet-beta.solana.com FROM TO
```

Reste à faire pour le direct en quelques secondes : un suiveur qui lit chaque
nouveau bloc définitif, garde `signature → (slot, index, heure)` pour l'heure
ouverte (~1 M d'entrées, ~80 Mo) et l'écrit au scellement.

## Questions à poser à PumpAPI (Telegram `t.me/pumpapi_devs`)

1. Pouvez-vous ajouter l'index de la transaction dans le bloc (et de
   l'instruction) au flux et aux archives ?
2. `block` est-il le slot ? À quel niveau de confirmation publiez-vous ?
3. Publiez-vous des trades de slots ensuite sautés ? Un message
   d'annulation ou un champ « finalisé » est-il prévu ?
4. Une transaction échouée peut-elle apparaître ?
5. `timestamp` : heure de réception ou heure du bloc ? Pouvez-vous ajouter
   l'heure du bloc ?
6. Une offre payante donne-t-elle ces champs ?

Sources : [Helius plans](https://www.helius.dev/docs/billing/plans),
[crédits Helius](https://www.helius.dev/docs/billing/credits),
[gTFA](https://www.helius.dev/docs/rpc/gettransactionsforaddress),
[Chainstack pricing](https://chainstack.com/pricing/),
[QuickNode crédits](https://www.quicknode.com/api-credits/sol),
[SQD pricing](https://docs.sqd.dev/en/portal/pricing),
[SQD portail privé](https://docs.sqd.dev/en/portal/self-hosting),
[PumpAPI stream](https://pumpapi.io/stream),
[fermeture ShredStream](https://docs.jito.wtf/lowlatencytxnfeed/),
[comparatif gRPC](https://rpcfast.com/blog/best-solana-grpc-providers),
[Subglow](https://subglow.io/), [PublicNode](https://solana.publicnode.com/),
[Old Faithful](https://files.old-faithful.net/).
