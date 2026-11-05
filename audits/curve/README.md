# Temps de reconstruction d'une courbe, 4 novembre 2026

Mesure réelle sur cette machine : médiane **1,788 s**, minimum **1,652 s**, maximum
**1,838 s**, sur cinq exécutions consécutives du binaire release. Même résultat
JSON vérifié à chaque exécution, sans échec. Le cache disque n'est pas contrôlé.

L'entrée est l'archive binaire du 14 octobre de 00 h à 01 h UTC. Le token SUSAN
retourne 296 enregistrements et 296 trades dans `breakdown`, qui produisent
**5 bougies d'une minute**. Ce n'est donc pas un test d'un token actif sur toute
l'heure, ni sur plusieurs semaines. Les 5 blocs sélectionnés font lire
10 209 271 octets compressés et décoder 81 920 enregistrements, dont seulement
296 concernent ce token.

Le chronométrage inclut le lancement du processus `pumpapi-pack query`, l'index
SQLite, la lecture du fichier, la décompression, le décodage binaire, le filtrage,
la sérialisation JSON des événements, puis leur parsing et agrégation en OHLCV.
La dernière étape prend entre 2,508 et 3,024 ms, médiane 2,543 ms. Le résultat de
1597 octets est réellement produit et identique entre les cinq essais.

Le temps CPU du groupe des cinq essais est de 8,377 s utilisateur et 0,328 s
système pour 8,780 s écoulées. Le coût est principalement dans la requête qui
matérialise des blocs entiers et restitue du JSON. Ces données n'isolent pas la
part exacte de la décompression, du décodage ou de la sérialisation ; aucun gain
d'une optimisation particulière n'est affirmé. Charge initiale 2,39 pour 12 CPU
logiques ; un seul processus de requête lancé à la fois.

Les bougies sont **indicatives** : prix moyen `quoteAmount/tokenAmount` des éléments
buy/sell du breakdown, ordre et timestamp du fournisseur. Les pools et devises de
cotation restent séparés ; aucun montant net de premier niveau ne remplace les
trades du breakdown. L'ordre d'exécution n'est pas certifié, les prix sont des
ratios descriptifs et non des cotations d'exécution d'une nouvelle position.
Aucun calcul d'entrée/sortie ou de TP/SL ajouté.

Pour plusieurs semaines, il faut encore mesurer un index/lecteur plus sélectif
et des bougies préagrégées au moment de l'import. Une réponse locale en environ
100 ms à 1 s pour quelques milliers de bougies est un objectif de conception,
pas une performance démontrée par ce test. Le rendu d'une interface utilisateur,
le transport réseau et la simulation ne sont pas inclus.

## Reproduire

```sh
cargo build --release --manifest-path token-history/Cargo.toml --bin pumpapi-pack --example bench_curve
cargo run --release --manifest-path token-history/Cargo.toml --example bench_curve -- \
  token-history/data/source-audit/packed-v1-2026-10-14-00 \
  Hhw2vhDnhy6KVPUNFgYM4rCHXzZRkAj2nupVkLqnpump \
  token-history/data/source-audit/nouveau-bench-curve
```

Le répertoire de sortie doit être neuf. Il contient le rapport et les bougies.
La sortie de chaque requête est limitée à 64 Mio. Une erreur ou un résultat vide
fait échouer le test au lieu de produire une mesure de succès. Un test unitaire
vérifie la somme brute des trades d'un breakdown et la séparation des devises.

Concernant la source, [PumpAPI](https://pumpapi.io/historical-replay) indique que
ses archives enregistrent les événements de son flux live au même format.
Le choix archive/stream ne corrige donc pas les champs absents du flux ; il
change la latence, le rattrapage et le mode de livraison.
