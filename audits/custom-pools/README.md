# Pools PumpSwap « custom » : pourquoi la réserve ne s'enchaîne pas (2026-11-10)

## Conclusion

**La piste Token-2022 (frais de transfert) est fausse.** La vraie cause : dans
presque tous les pools custom qui cassent, le pool est **inversé on-chain** :
le SOL (WSOL) est le `base_mint` du pool et le token est son `quote_mint`.
PumpSwap prend ses frais côté quote, donc ici **en tokens**. Le fournisseur,
lui, calcule `tokensInPool` comme « réserve avant le trade ± `tokenAmount` »
sans ces frais. La vraie réserve diffère donc des frais du trade, et l'écart
réapparaît à la ligne suivante, qui repart de la vraie réserve.

Chiffres (heure 2026-11-07-04, paires de lignes d'un même pool, `counts.json`) :

| Pools | Paires | S'enchaînent |
| --- | ---: | ---: |
| créés par pump (base = token) | 361 349 | 100 % |
| custom, quote SOL (fournisseur) | 270 844 | 0,36 % |
| custom, autre quote | 411 | 87 % |

Ensemble pump-amm : 57 % des paires s'enchaînent (les « 53 à 60 % » de
`docs/WALLET_READ_COST.md` § 3). Avec la correction ci-dessous : **≈ 97 %**.

## Ce qui a été vérifié

1. **Extensions des mints.** Les lignes du fournisseur portent `tokenProgram`
   et `tokenExtensions` : sur 2 841 pools pump-amm de l'heure, **aucun** mint
   n'a `transferFeeConfig`. 5 pools custom ont un `transferHook`, et ils
   s'enchaînent. Et 60 pools custom en SPL Token classique (qui ne peut pas
   avoir d'extension) cassent aussi : 856 paires justes sur 10 502.
   Vérifié en RPC (`getAccountInfo` jsonParsed) sur 25 mints : aucun frais de
   transfert, aucun intérêt (`rpc_pools.json`).
2. **Sens du pool on-chain.** `getAccountInfo` sur le compte du pool (octets
   43 à 107 : `base_mint`, `quote_mint`) pour 15 pools qui cassent (taux 0 à
   0,02 %) et 10 qui s'enchaînent (8 custom, 2 pump), `rpc_pools.json` :
   **15/15 pools qui cassent ont le token en quote** (5 en SPL Token, 10 en
   Token-2022) ; **10/10 pools qui s'enchaînent ont le token en base**.
3. **L'écart est exactement les frais de la ligne précédente** (`lag_an.py`,
   pools custom quote SOL, deux lignes à une opération, unités brutes) :
   - après un achat de `X` tokens : écart = `+ceil(X × 25 / 10 000)` dans
     176 561 cas : la part LP (0,25 %) reste dans le pool ;
   - après une vente de `X` : écart = `−ceil(y × 5 / 10 000)`, où `y` est le
     montant hors frais (`y + ceil(25y/10⁴) + ceil(5y/10⁴) = X`), dans 73 152
     cas : la part protocole (0,05 %) part ailleurs ;
   - 423 de plus à 2 unités près ; restent 5 942 (2,3 %) inexpliqués, et
     39 288 lignes à plusieurs opérations non testées.
   Les réserves en SOL de ces pools s'enchaînent, elles, exactement.
4. **Transactions réelles** (`getBlock` puis `getTransaction`, pool
   `Cfsn5dJG…`, heure 2026-11-07-15, `tx_samples.json`). Le solde du coffre
   token du pool avant/après chaque transaction :
   - achat ligne `54VRaF` : `tokenAmount` = 540 401 020 456. Le coffre perd
     539 050 017 904, donc 1 351 002 552 de moins (= 0,25 %, arrondi au
     dessus). Le trader reçoit 538 779 817 393 (0,30 % de moins que
     `tokenAmount`). Deux comptes de frais reçoivent 135 100 256 et
     135 100 255. Le `tokensInPool` du fournisseur vaut exactement « coffre
     avant − `tokenAmount` » (128 838 489 299 910) ; la vraie réserve après
     est 128 839 840 302 462 ;
   - vente ligne `Cm3CCG` : le trader paie 601 247 588 755 = `tokenAmount`.
     Le coffre reçoit 299 724 621 de moins (0,05 %, envoyés aux deux comptes
     de frais). `tokensInPool` = « coffre avant + `tokenAmount` » ;
   - la ligne suivante repart toujours du vrai solde du coffre.
5. **Autres pistes écartées.** L'ordre dans le slot n'y est pour rien
   (vérifié par `an2.py` et `docs/ORDER.md`). Les trois transactions du slot
   466558088 ont bien chacune leur ligne, donc ce ne sont pas des lignes
   manquantes. Le `quoteMint` du fournisseur est SOL pour les deux sens de
   pool : il ne montre pas l'inversion.

## Conséquences pour l'utilisateur

- Sur ces pools, **un achat rapporte 0,30 % de tokens de moins que
  `tokenAmount`** : le fournisseur donne le montant avant frais. Pour une
  vente, `tokenAmount` est bien ce que le trader paie.
- `tokensInPool` est faux de la part de frais restée dans le pool (achat) ou
  partie (vente). La ligne suivante, elle, part de la vraie réserve.

## Repérer ces pools sans RPC

Sur l'heure 2026-11-07-15, les lignes des pools inversés portent
`virtualTokensInPool` (toujours 0) et pas `virtualQuoteInPool`. Les pools
custom normaux portent `virtualQuoteInPool`. 195 pools sur 195 avec
`virtualTokensInPool` cassent ; 48 sur 53 avec `virtualQuoteInPool`
s'enchaînent. Le stockage garde déjà ces deux champs (`row.rs`,
`X_V_TOKENS_POOL` / `X_V_QUOTE_POOL`). Le RPC (`base_mint` = WSOL) reste la
preuve. Le signal est à confirmer sur d'autres heures.

## Correction proposée (non implémentée, `batch.rs` est en cours ailleurs)

Dans `chain()`, on garde pour chaque pool la correction `adj` de la ligne
précédente, en plus de sa réserve. La ligne `k` s'enchaîne si
`R[k] = R[k−1] + delta[k] + adj[k−1]`. `adj` vaut 0, sauf pour une ligne à une
seule opération d'un pool inversé (`poolCreatedBy = custom` et
`virtualTokensInPool` présent), avec `X` = `token_raw` :

- achat : `adj = ceil(X × lp_bps / 10 000)`, avec `lp_bps = 25` ;
- vente : `adj = −ceil(y × pr_bps / 10 000)`, avec `pr_bps = 5` et `y` le plus
  grand entier tel que `y + ceil(25y/10⁴) + ceil(5y/10⁴) ≤ X` (à peu près
  `y = X × 10 000 / 10 030`). La formule `−round(X × 5 / 10 030)` tombe à 1
  unité près ;
- tolérance de ±2 unités brutes (les frais protocole sont versés à deux
  comptes, chacun arrondi).

`lp_bps + pr_bps = poolFeeRate × 10 000 = 30` : tous les pools custom de
l'heure ont `poolFeeRate = 0.003`. Pour le reste, on peut tirer `lp_bps` de la
config globale PumpSwap. La vraie réserve après la ligne `k` vaut
`R[k] + adj[k]`. Un flag `invertedPool` (bit libre de `MarketFlag`) aiderait
aussi les backtests, à cause des 0,30 % en moins sur les achats.

## Fichiers

- `counts.json` : chiffres agrégés ci-dessus.
- `rpc_pools.json` : 25 pools échantillons (pool, mint, sens on-chain,
  programme du mint, extensions, taux d'enchaînement).
- `tx_samples.json` : 3 lignes consécutives du pool `Cfsn5dJG…` et les 6
  transactions de leurs slots (soldes du coffre, deltas des autres comptes).
- `pools_an.py`, `lag_an.py` : analyses sur un vidage JSON d'une heure
  (`examples/dump_rows.rs`, lignes pump-amm). `rpc_pools.py`, `tx_pick.py` :
  requêtes RPC publiques (≤ 1 req/s).

## Correction appliquée (2026-11-10)

`chain()` (`crates/history-columns/src/batch.rs`) applique maintenant la
correction ci-dessus, pour chaque trade d'une ligne d'un pool inversé, avec le
bit `invertedPool` (512) de `market.flags`. Mesure sur les 24 heures réelles
mises à niveau (`examples/chain_rate.rs`) :

| Heure | Pools inversés, lignes vérifiées | s'enchaînent | Pumpswap, tout | Pumpfun |
| --- | ---: | ---: | ---: | ---: |
| 2026-11-07-04 | 320 712 | 78,0 % (0,4 % avant) | 89,8 % | 99,999 % |
| 2026-11-07-15 | 326 664 | 79,8 % | 92,1 % | 99,999 % |

Lignes à une opération des pools inversés : 92 à 94 %. Lignes à plusieurs
opérations de ces pools (≈ 16 %) : 0 %, cause non trouvée (le fournisseur
semble calculer ces réserves autrement) ; elles gardent `chainBreak`.
