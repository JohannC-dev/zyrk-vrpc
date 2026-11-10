# Audit de l'ordre on-chain, 10 novembre 2026

Branche `feat/thp2-block-order`. Copie locale de 24 heures réelles de la prod
(`2026-11-06-16` à `2026-11-07-15`, signatures déjà retirées : jointure par
contenu). Source : SQD Portal public. Aucun accès en écriture à la prod.
Conception et décisions : [docs/ORDER.md](../../docs/ORDER.md).

## Reproduire

```sh
cargo build --release --bin history2 --example order_audit
# une copie du magasin (index version 1), puis :
target/release/history2 order-hours STORE --hours 2026-11-07-12
target/release/examples/order_audit STORE 2026-11-07-12
python3 -I audits/order/rpc_check.py SQD_BLOCKS.jsonl.zst 40   # contre le RPC public
python3 -I audits/order/sqd_lag.py                             # retard du portail
```

`history2 order-hours … --saved FICHIER` rejoue des blocs enregistrés au lieu
d'interroger le portail.

## Résultats

| Heure | Lignes | Jointes | Opérations achat/vente jointes | Fantômes (`NOT_FINALIZED`) | `order.t2` | Durée |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-11-07 12 h | 780 415 | 779 378 (99,87 %) | 801 094 / 801 096 | 0 | 895 214 o | 110 s (blocs enregistrés) ; 295 s de téléchargement |
| 2026-11-07 13 h | 845 223 | 843 854 (99,84 %) | 865 216 / 865 296 | 74 | 994 521 o | 572 s (portail) |

Autres heures : voir `hours-more.json` (même format) quand présent.

Les lignes non jointes restantes sont surtout des distributions de frais
`creator` sans mint (`NO_KEY`, ~1 000 à 1 300 par heure).

**Ordre fournisseur contre ordre réel** (`audit-*.json`,
`provider_vs_chain_in_slot`) :

| Heure | Paires voisines d'un slot | Inversées | Même pool | Inversées dans un pool |
| --- | ---: | ---: | ---: | ---: |
| 12 h | 751 842 | 187 407 (24,9 %) | 226 054 | 0 |
| 13 h | 816 913 | 188 522 (23,1 %) | 241 262 | 0 |

**Vérification indépendante de SQD** (`rpc_check.py`) : 40 slots tirés au
hasard dans l'heure 12 h, 1 844 transactions, même index et même signature
que `getBlock` du RPC public Solana ; même heure de bloc pour les 40 blocs.

**Trades fantômes** : les slots 466536017 et 466536018 (heure 13 h, 74 lignes
PumpAPI) sont déclarés sautés par le RPC public (`getBlocks` 466536010 à
466536025 passe de 466536016 à 466536020).

**Retard du portail** (`sqd_lag.py`, 188 blocs) : un bloc finalisé est servi
0,7 s au plus tôt, 2,5 s en médiane, 4,0 s au 90e centile et 4,9 s au plus
tard après son heure de bloc (précision 1 s).

**Débit du portail public** : ~1 000 blocs (40 à 45 Mio de JSON) par
réponse, en ~21 s ; réponses 529 « overloaded » réessayées après 10 s (4 à 10
par heure de données). Une heure de données : 17 réponses, 479 Mo transférés
(gzip), 5 à 10 min.

**Mémoire** : ~400 Mo (lignes de l'heure en mémoire, blocs en flux).
