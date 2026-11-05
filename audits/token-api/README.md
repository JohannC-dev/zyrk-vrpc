# Stockage de token-api sur THP2

Mesure locale du 5 novembre 2026, sans accès VPS. Le magasin réel de 48 heures
n’est pas présent sur cette machine. Le jeu synthétique contient 200 000
opérations, 666 mints, 8 000 wallets, des adresses base58 de 32 octets et une
signature de 64 octets à forte entropie par ligne. Graine 1 ; 89 opérations
par slot de 400 ms, soit 801 000 opérations/heure. Les champs et montants sont
produits par `examples/thp2_service_storage.rs`.

Le banc construit une source THP1 puis exécute les vrais `history2 build` et
`history2 verify` avec comparaison à la source. Il supprime ensuite les
signatures par `history2 drop-sigs`, comme le collecteur après leur expiration.
Les tailles incluent tous les fichiers THP2, index, dictionnaire, blocs,
sidecar et rapports, y compris les pages libres SQLite. Il n’y a pas de WAL
sur ce magasin DELETE. La source de construction est exclue du total THP2.

| Mesure | Octets |
| --- | ---: |
| THP2 avec les signatures de tout le jeu | 19 364 420 |
| THP2 après retrait des signatures | 6 564 420 |
| Signatures retirées | 12 800 000 |
| Stockage ajouté par l’API | **0** |

THP2 seul représente **32,8221 octets/opération sur ce jeu synthétique**.
Le test répète cinq fois les lectures token, wallet, volume et cumul. À chaque
passe, les volumes comptent exactement les 200 000 opérations. Les réponses
token ont la même empreinte SHA-256 ; les fichiers du magasin gardent leurs
tailles et leurs SHA-256. Aucune écriture ni fichier de service n’est créé.
Les résultats bruts sont dans [thp2-service-storage.json](thp2-service-storage.json).
Une construction, cinq passes de requêtes ; aucune mesure de débit ou de
latence n’est revendiquée. La charge machine n’influence pas le compte d’octets.

L’ancien schéma 3 a aussi été mesuré avant l’abandon de la compaction, sur les
mêmes 200 000 opérations et la même graine, avec signatures et adresses
réalistes, toutes publiées, WAL checkpointé : **202 768 384 octets**, soit
**1 013,84192 octets/opération**. Cela explique l’écart avec l’ancien banc
à 735 octets/opération, dont les signatures étaient `sigN` et les wallets
courts. Le constat brut est conservé dans [legacy-schema3-storage.json](legacy-schema3-storage.json).
Cette ancienne base n’entre plus dans l’architecture ni dans le banc
livré. Les réponses du contrat 2 ne sont pas équivalentes au contrat 1.

## Projection, distincte des mesures

L’audit [THP2 réel sur 48 h](../thp2/README.md) mesure 1 566 560 839 octets,
signatures retirées. Une extrapolation linéaire sur 30 jours donne
**23 498 412 585 octets, soit 23,50 Go décimaux**, plus **0 octet de copie API**.
Il ne s’agit pas d’une mesure réelle sur 30 jours. On ne projette pas le
ratio synthétique de 32,8221 octets sur un mois réel.

Le budget disque doit aussi contenir les signatures récentes, les journaux
live/scellés gardés 48 heures, les temporaires de réparation, les journaux
Docker et les éventuelles sauvegardes locales. Ces postes ne sont pas mesurés
sur le VPS ici. Le surcoût de la copie API a disparu ; un total de production
inférieur à 30–40 Go n’est pas certifié par cette mesure. Une ancienne base
`serve.sqlite` conservée pour rollback continue d’occuper son espace.

## Reproduction

```sh
cargo build --release --locked --bin history2 --bin token-api --example thp2_service_storage
target/release/examples/thp2_service_storage /tmp/thp2-service-storage 200000 1
```

La cible doit être neuve. La génération se limite à 200 000 opérations pour
que le jeu reste dans une seule heure. Le banc échoue sur une construction,
une vérification, un compte d’opérations ou une empreinte de fichier incorrects.
La publication live utilise au plus 10 000 événements / 32 Mio de JSON et
100 000 cumuls en mémoire ; elle n’ajoute aucun stockage persistant.
