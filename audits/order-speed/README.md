# Vitesse du rattrapage de l'ordre (`order.t2`), 10 novembre 2026

Branche `research/order-backfill-speed` (sur `feat/thp2-storage-v2`).
Recherche et prototype, rien de déployé, prod seulement lue (un test réseau
de 3 requêtes depuis le serveur). Données réelles SQD, heure 2026-11-07 14 h
(953 539 lignes, 16 825 blocs). Volume total demandé à SQD pendant l'étude :
~3,5 heures de données.

## Où part le temps (mesuré)

Heure complète, 3 connexions, client actuel (`base.json`) :

| Poste | Valeur |
| --- | ---: |
| Total | 866 s |
| Relecture des lignes de l'heure (disque, ce PC, à froid) | 433 s (43 s à chaud) |
| Récupération SQD (horloge) | 318 s |
| … refus « surchargé » 529, 10 s d'attente chacun | 47 refus = 470 s d'attente cumulée (~157 s par connexion) |
| … attente du premier octet | 18 s cumulées |
| … décodage JSON + événements (CPU, dans le fil de lecture) | 123 s cumulées (~41 s par connexion) |
| … reste : flux du corps de réponse | ~96 s par connexion |
| Appariement + écriture | ~1–4 s |
| Octets reçus | 966 Mo, **non compressés** |

- Le client demande `gzip` ; le portail ne compresse qu'en **zstd**
  (`content-encoding: zstd`) et répond en clair sinon.
- Les 529 arrivent en 0,1 s, au hasard, sur le PC comme sur le serveur, même
  avec une seule requête : surcharge générale du portail, pas un quota par
  connexion. Une requête acceptée livre 20–25 Mo compressés en 1 à 3 s
  (parfois 19 s).
- Le débit du serveur vers SQD est le même que celui du PC (16 Mo/s sur une
  requête) : le réseau du serveur n'est pas le frein.
- La lecture des lignes passe **avant** la récupération (pas en même temps).

## Nombre de connexions (4 800 blocs, zstd + champs minimaux, `knee*.json`)

| Connexions | 1 | 2 | 3 | 4 | 6 | 8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Durée (s) | 98 | 109 | 74 | 70 | 86 | 56 |
| Blocs/s | 49 | 44 | 65 | 68 | 56 | 86 |
| Refus | 1 | 8 | 0 | 5 | 10 | 8 (dont un 429) |

Le coude est à 3–4. Au-delà, les gains sont faibles et irréguliers : chaque
tour attend la connexion la plus lente (à 8, de 5 à 56 s selon la
connexion), et les refus augmentent. Le premier 429 (limite de débit)
apparaît à 8. La doc SQD donne 20 requêtes par 10 s pour le portail public
(page EVM) ; on en fait bien moins (~1 requête toutes les 5 s) : ce n'est pas
cette limite qui freine. Test PC et serveur ensemble : chacun a été servi
aussi vite que seul, rien n'indique de limite par adresse IP (mesure courte).

## Moins d'octets (mesuré)

| | Sur le fil | Décodé | Récupération |
| --- | ---: | ---: | ---: |
| Aujourd'hui (clair, tous les champs) | 966 Mo | 966 Mo | 318 s |
| zstd + champs minimaux (`f3.json`, marges comprises) | 521 Mo (**−46 %**) | 911 Mo | 268 s |

Détail sur 294 blocs : zstd seul −43 % ; retirer les signatures et
`isCommitted` −13 % du décodé. 65 % du volume reste le champ `data` des
événements, que le portail ne sait pas couper (filtre `d8` seulement, le type
d'événement est aux octets 8–16). Pas de filtre plus fin possible.
Les signatures ne servent qu'à la jointure par signature des 2 dernières
heures (`sigs.bin`) : le rattrapage n'en a pas besoin. Prototype :
`ORDER_SQD_MINIMAL=1`, zstd par défaut (`ORDER_SQD_IDENTITY=1` pour l'ancien
comportement).

## Plusieurs machines (prototype)

```sh
# PC (aucune ligne THP2 nécessaire)
ORDER_SQD_MINIMAL=1 history2 order-fetch --hours 2026-10-11-00..2026-10-25-23 --out chain/
rsync -a chain/ serveur:/data/order-chain/
# serveur
history2 order-ingest /data/thp2 --in /data/order-chain
```

- `order-fetch` suit la chaîne de blocs en continu sur la plage (marge de
  2 min de chaque côté), découpe par heure de bloc :
  `chain-<heure>.bin.zst` + `chain-<heure>.json` (premier/dernier slot, hash
  du parent du premier bloc, hash du dernier, nombre de blocs, SHA-256).
  Écriture temporaire, synchronisée, renommée, manifeste en dernier.
  **Reprise** : une heure complète déjà là n'est pas refaite, la suite
  repart au slot qui suit le dernier gardé, donc la chaîne reste liée.
- `order-ingest` vérifie le SHA-256, chaque bloc lié au précédent, chaque
  fichier lié au précédent ; ne traite que les heures dont **toutes** les
  plages de slots sont couvertes par une chaîne liée (les autres restent à
  `order-hours`) ; installe avec la même révision liée aux lignes qu'`order-hours`
  (heure modifiée entre-temps : ignorée). Une heure déjà ordonnée pour ses
  lignes actuelles n'est pas refaite : **idempotent**.
- Vérifié : `order.t2` produit par `order-ingest` **identique octet pour
  octet** à celui d'`order-hours` (heure 14 h) ; 2ᵉ passe : rien à faire ;
  fichier abîmé d'un bit : refusé, l'ancien `order.t2` intact ; heure non
  couverte (13 h) : laissée de côté. Test unitaire
  `summaries_round_trip_and_refuse_damage_or_gaps`.
- **Taille du résumé : 39,6 Mo par heure** (2,4 Ko par bloc, zstd 19), soit
  ~28 Go à 30 jours, ~57 Go à 60 jours à envoyer au serveur.
- Ingestion sur le serveur : 48 s par heure (43 s de relecture des lignes,
  ~4 s d'appariement), sans réseau.

## Projections

Base : ~333 s par heure aujourd'hui (prod 300–358 s), ~265 s avec zstd +
champs minimaux. Deux machines : débit additionné (pas de limite par IP
observée), l'ingestion sur le serveur tourne en parallèle de sa propre
récupération.

| Situation | 30 jours | 60 jours | Téléchargé SQD (30 j / 60 j) | Autres transferts |
| --- | ---: | ---: | ---: | --- |
| Serveur seul, aujourd'hui | ~2,8 j | ~5,6 j | ~700 Go / 1,4 To | — |
| Serveur, moins d'octets | ~2,2 j | ~4,4 j | ~360 Go / 720 Go | — |
| Serveur + PC | ~1,4 j | ~2,8 j | ~700 Go / 1,4 To (moitié chacun) | ~14 / 28 Go PC → serveur |
| **Serveur + PC + moins d'octets** | **~1,1 j** | **~2,2 j** | ~360 Go / 720 Go (moitié chacun) | ~14 / 28 Go PC → serveur |
| SQD Starter 99 $/mois | ~1,5 j (si 5 Mo/s tenus) | ~3 j | 25 Go/mois inclus puis bridé : ~400 $ avec 3 extensions de 250 Go | clé requise |

Gains logiciels possibles en plus, **non mesurés** : décoder dans un autre
fil que la lecture (le décodage prend 13 à 28 % du temps d'une connexion),
une file de travail sans barrière par tour (la connexion lente bloque les
autres), relire les lignes de l'heure suivante pendant la récupération.

## Risques

- La page de tarifs de SQD (facturation « publiée avant lancement », pas
  active) présente le portail Public et Testing comme réservé à
  l'évaluation, ~0,1 Mo/s et ~50 Mo par mois. On télécharge déjà ~1 Go par
  heure. Rien n'est appliqué aujourd'hui, mais le portail public peut
  être bridé ou coupé sans préavis ; une 2ᵉ machine double notre empreinte.
- 529 fréquents ; un 429 vu à 8 connexions. Rester à 3 connexions par
  machine, respecter `Retry-After` (déjà fait).
- PC allumé ~1 jour (30 j) ou ~2 jours (60 j) ; interruption sans danger
  (reprise), mais le temps s'allonge d'autant.
- Starter : clé et compte nécessaires (non créés), facturation pas encore
  ouverte, quota mensuel trop petit pour un rattrapage.

Sources : [tarifs SQD](https://sqd.dev/pricing),
[quickstart EVM (20 req/10 s)](https://docs.sqd.dev/en/portal/evm/quickstart),
[API Solana](https://docs.sqd.dev/en/portal/solana/api).
