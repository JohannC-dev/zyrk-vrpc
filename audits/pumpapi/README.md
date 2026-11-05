# Audit PumpAPI du 4 novembre 2026

Verdict : accès en masse fonctionnel et données économiques utiles, mais la source
n'est pas validée seule pour une simulation d'entrée après une transaction.
Le format de stockage testé ne satisfait pas encore le budget de **30 Go pour
21 jours**, index compris. Aucun import de plusieurs semaines n'est lancé.

## Mesures réelles

Deux archives publiques entièrement téléchargées et décodées sur cette machine.
Aucune connexion au VPS. HTTP 200, taille exacte de 577737145 et 512704918 octets.
Le premier téléchargement correspond à la taille du manifeste du 14 octobre.
La décompression zstd a atteint la fin sans erreur ; toutes les lignes ont été
analysées. Cela valide les fichiers reçus, pas leur exhaustivité sur la chaîne.

| Mesure | 14 octobre, 00 h UTC | 3 novembre, 12 h UTC |
| --- | ---: | ---: |
| Lignes de tous protocoles | 2 577 087 | 2 050 073 |
| Événements Pump.fun/PumpSwap | 1 050 341 | 605 534 |
| Lignes buy/sell, parfois agrégées | 1 035 550 | 588 694 |
| Lignes avec plusieurs éléments breakdown | 32 976 | 23 670 |
| JSON Pump complet compressé, octets | 280 747 611 | 192 108 676 |
| JSON allégé compressé, octets | 201 250 105 | 123 553 703 |
| Index SQLite, octets | 5 566 464 | 3 387 392 |
| Total allégé et index, octets | 206 816 569 | 126 941 095 |

Les rapports JSON adjacents conservent les comptes par action, les champs présents,
les bornes temporelles et les paramètres. Une seule exécution par archive.
Le JSON complet filtré a été compressé en mémoire pour compter ses octets, sans
être conservé. Le JSON allégé et son index ont réellement été écrits sur disque.
Zstd niveau 3, segments d'environ 4 Mio de JSON complet, index `(mint, segment)`.
Les segments stockés conservent les littéraux numériques sans conversion en f64.

Le format allégé retire noms, URI, prix dérivés, capitalisations, soldes des
wallets et contexte des programmes externes. Il conserve notamment les signatures,
réserves, frais, paramètres, breakdown et tous les champs inconnus. Cette suppression
de contexte reste expérimentale, et n'est pas une validation du contrat de simulation.

Projections arithmétiques pour 504 heures, en supposant chaque heure identique à
l'échantillon : **104,24 Go** depuis le 14 octobre, **63,98 Go** depuis le 3 novembre.
Ce ne sont ni un intervalle de confiance ni une mesure de trois semaines. Le budget
30 Go autorise en moyenne 59,52 Mo par heure, y compris les index. Il reste à tester
un encodage binaire avec dictionnaires d'identités et métadonnées partagées, ainsi
que le coût des informations manquantes. Passer aux bougies ferait perdre le besoin
fonctionnel. Ne pas annoncer que 30 Go sont acquis.

Les téléchargements ont duré 25,81 et 13,91 secondes. L'audit local complet a pris
66,45 et 51,05 secondes, avec chevauchement des deux traitements. Ce sont des
observations uniques, sans profilage de limiteur ni garantie de débit soutenu.
La machine avait 12 CPU logiques et une charge d'environ 2,15 avant l'essai.
Aucun délai de rattrapage nocturne n'est déduit de ces mesures.

## Qualité pour notre besoin

- Les deux fichiers contiennent créations, trades, migrations, liquidité et
  distributions de frais. Le filtrage garde toutes les actions des deux protocoles.
  Les transferts génériques sans champ `pool` ne sont pas inclus. La couverture de
  changements de coffre hors invocation Pump reste à établir.
- Aucun champ d'index de transaction/instruction, de hash de bloc ou de statut de
  finalité n'a été observé parmi les trades des deux heures. Le slot est présent.
- Sur le bloc 456631810, 65 lignes rejoignent une signature de la réponse SQD
  finalisée. Il y a 24 retours en arrière d'index de transaction dans leur ordre
  d'archive. Par exemple, la transaction 735 apparaît avant la 733. Aucun retour
  en arrière **au sein d'un même pool** n'a été observé sur ce bloc. Cela ne prouve
  pas l'ordre par pool sur toute la période. Le fichier n'est pas un ordre global
  d'exécution. Le numéro de ligne est conservé comme provenance, jamais comme index
  de transaction. Le timestamp fournisseur à la milliseconde n'est pas une preuve
  d'ordre ; l'événement Anchor de ce bloc indique 1791935999 secondes.
- Un événement peut être une agrégation nette. L'exemple conservé dans
  `examples-2026-10-14-00.json` regroupe un achat de 5657486.472431 tokens et une vente
  de 5629842.680858 tokens. Son `tokenAmount` est 27643.791573. Additionner seulement
  les montants de premier niveau fausserait le volume brut. `breakdown` est requis,
  mais ne fournit pas les chemins d'instruction ou états intermédiaires.
- Aucun montant de token de base ni réserve de base testé ne dépasse la précision
  annoncée par `decimals` dans ces deux heures. Ce contrôle teste la grille décimale,
  pas l'exactitude par rapport à la chaîne. Les décimales de cotation ne sont pas
  fournies systématiquement et ne doivent pas être supposées égales à neuf.
- Recoupement manuel de cas du bloc SQD : le trade Pump.fun du token SUSAN donne
  3803484967626 unités, soit exactement 3803484.967626 dans PumpAPI. Ses réserves
  correspondent aussi. Pour l'achat PumpSwap de VEIL, les réserves Anchor de base
  sont 11892820923771 **avant** le swap et la sortie vaut 353954983 ; leur différence
  donne 11892466.968788 tokens, la réserve publiée par PumpAPI. La convention
  avant/après ne doit donc pas être déduite du seul nom de champ.
- Le taux global `poolFeeRate` est présent sur tous les trades inspectés, mais ne
  remplace pas tous les frais/configurations du programme. Les événements Anchor
  exposent notamment des composantes protocol/creator/LP et cashback/buyback que
  le contrat de simulation doit distinguer.

Conclusion pour l'acquisition : PumpAPI peut servir de source de découverte et de
rattrapage à enrichir. Pour une base validée, il faut rétablir l'ordre depuis une
source de chaîne, vérifier les quantités/réserves et la finalité, puis mesurer un
format binaire complet avant de télécharger des semaines. Aucun moteur TP/SL ajouté.

## Outils Rust reproductibles

Depuis la racine du worktree, après avoir téléchargé une archive publique :

```sh
cargo run --release --manifest-path token-history/Cargo.toml --bin pumpapi-audit -- \
  token-history/data/source-audit/pumpapi-2026-10-14-00.jsonl.zst \
  token-history/data/source-audit/nouvel-audit \
  token-history/data/source-audit/sqd-456631810.jsonl

cargo run --release --manifest-path token-history/Cargo.toml --example pumpapi_query -- \
  token-history/data/source-audit/nouvel-audit \
  Hhw2vhDnhy6KVPUNFgYM4rCHXzZRkAj2nupVkLqnpump
```

Le troisième argument de l'audit est une référence SQD facultative. L'entrée peut
être du JSONL brut ou zstd. Le répertoire de sortie doit être neuf ; un rapport
n'est écrit qu'après lecture complète. Une interruption laisse un répertoire
incomplet qu'il ne faut pas considérer comme importé. Ce n'est pas un importeur
reprenable de production. Limites : ligne 8 Mio, fenêtre zstd 128 Mio, entrée
décompressée 16 Gio, fichier compressé de sortie 2 Gio. L'index est en plus.

Une requête réelle sur le token SUSAN a rendu 296 enregistrements en 0,252 seconde
sur cette heure, cache local non contrôlé. Ce test confirme la lecture de l'index
et des segments, pas la latence sur trois semaines. La requête conserve l'ordre
fournisseur et ne calcule aucun prix/volume/TP/SL.

Tests : précision décimale, index et relecture zstd, filtrage, conservation du
breakdown, inversion connue de transactions, refus d'écrasement et archive
tronquée sans rapport de succès. Les tests du pipeline RPC restent passants.

Sources officielles : [archives](https://pumpapi.io/historical-replay),
[schéma du flux](https://pumpapi.io/stream),
[référence Solana SQD](https://docs.sqd.dev/en/portal/solana/api).

## Suite : encodage binaire propre

Un [second essai avec un format binaire](../packing/README.md) conserve tous les
champs du JSON allégé et réduit encore sa taille. Les projections ci-dessus
concernent uniquement le premier format JSON compressé, pas une limite sur la
compression que nous pouvons obtenir.
