# Conception de l’API historique Pump.fun / PumpSwap

Mise à jour : 2026-11-05. `token-api` lit maintenant le magasin THP2 existant.
La copie complète `serve.sqlite` et la vérification RPC par `getBlock` sont
retirées. Aucun déploiement n’a été effectué pour cette modification.

## Architecture

```text
PumpAPI WS → thp2-live (history2 live), conteneur du compose rust sur Contabo
                 │
                 └→ THP2 : index, blocs, bougies, signatures temporaires, journaux, gaps
                          │ volume nommé thp2-data, lecture seule
                          ▼
                    token-api, contrat 2 sur /internal/v1
                    ├→ historiques et volumes depuis les heures scellées
                    └→ publication des nouvelles trames live, tampon mémoire borné
                          │
                          ▼
                    Phoenix : HTTP public, WebSocket, signaux, quotas
                          │
                          ▼
                    Convex : comptes, clés, limites, usage agrégé
                          ▲
                    Next.js : connexion, clés, administration
```

Tout tourne en conteneurs : le compose `rust` lance `thp2-live` (seul écrivain)
et `token-api` (lecture seule) sur le même volume nommé `thp2-data`.
Le lecteur du format est partagé dans `src/thp2.rs` avec `history2`, qui garde
ses commandes de construction, vérification et `compare-archive`.

Phoenix n’accède ni aux fichiers ni à SQLite. Convex reste l’autorité des
comptes et des clés hachées. Next conserve la connexion Google via Convex Auth.
Ces composants et leurs politiques de compte ne sont pas modifiés.

## Décisions et conséquences

| Sujet | Comportement |
| --- | --- |
| Confiance | Politique de publication des archives PumpAPI ; aucune preuve RPC par opération. Le contrôle WS/archive de 1 064 958 événements sur une heure est documenté dans l’audit THP2 ; il ne prouve pas toutes les heures futures. |
| Historique | Lecture de `token_days`, `wallet_days`, blocs compressés et dictionnaire existants. Seulement les heures scellées ; fenêtre par défaut arrêtée à leur fin. |
| Ordre et identité | Heure, ligne fournisseur, index du breakdown. La signature ne participe pas à l’identité. Une réparation peut changer les positions et les identités. |
| Pagination | Curseur version 2, lié au périmètre et à la fenêtre. La révision de l’heure invalide les curseurs de listes après réparation. Une pagination de volume doit être recommencée après réparation. |
| Signatures | Sidecar existant seulement ; `null` après retrait, normalement deux heures après la fin de l’heure. Aucun exemplaire durable dans l’API. |
| Volumes | Bougies THP2 exactes à l’échelle décimale 18, somme achats + ventes sur tous les pools du mint. Pas de net top-level et pas de reconstruction depuis un prix flottant. |
| USD | Les prix fournisseur et la valorisation d’une opération restent exposés quand présents. La recherche de volume USD est retirée car les bougies n’enregistrent pas cette valorisation. |
| Couverture | `gaps`, heures absentes, frontière de rétention, fin des heures scellées, normalisation incomplète rencontrée. Sans `allow_partial`, une fenêtre incomplète répond 409. |
| Publication | Nouvelles trames des journaux live ; positions et séquence en mémoire. Tampon de 10 000 événements, au plus 32 Mio de JSON. Perte détectée par `gap` ; Phoenix se recale sans replay. |
| Cumuls historiques | Dérivés des bougies retenues avec `asOfMs`. Complets depuis création seulement si celle-ci reste observable et si la couverture est complète. |
| Cumuls live | Créations observées par ce processus puis opérations reçues sans interruption détectée ; au plus 100 000 cumuls en mémoire. Après redémarrage ou perte, les garanties sont retirées. |
| Signaux | Seuil strict `prev < seuil ≤ cum` pour un événement éligible et un cumul complet. Les cumuls inconnus valent `null`, jamais un faux zéro complet. |
| Contrat | `X-Contract-Version: 2`, chemins `/internal/v1` conservés. La gateway refuse 1 ; bascule coordonnée requise. |
| Sauvegarde | Sauvegarde du magasin THP2 complet, collecteur arrêté. Plus de sauvegarde de service ni de migration `serve.sqlite`. |

## Stockage mesuré

Banc local reproductible :

```sh
cargo build --release --locked --bin history2 --bin token-api --example thp2_service_storage
target/release/examples/thp2_service_storage /tmp/thp2-service-storage 200000 1
```

Jeu **synthétique**, 200 000 opérations, 666 mints, 8 000 wallets, adresses et
signatures de longueur réelle et à forte entropie. Construction THP2 réelle,
vérification contre la source, retrait des signatures par le vrai outil.

| Stockage | Octets mesurés |
| --- | ---: |
| THP2 du jeu, signatures présentes | 19 364 420 |
| THP2 du jeu, signatures retirées | 6 564 420 |
| Coût THP2 sans signatures | 32,8221 octets/opération |
| Copie ou index ajouté par token-api | **0** |

Cinq passes de lectures token/wallet/volume/cumul ont conservé les SHA-256 et
les tailles de tous les fichiers. Le volume compte exactement 200 000
opérations à chaque passe. Une construction, cinq passes de requêtes, aucune
mesure de performance de production. Le protocole et les résultats bruts sont
[dans l’audit de stockage](../audits/token-api/README.md).

Avant le changement de mission, le schéma 3 complet avait été mesuré à
202 768 384 octets pour ces 200 000 opérations publiées, soit 1 013,84192
octets/opération. L’ancien résultat à environ 735 utilisait notamment des
signatures `sigN` et des wallets courts. Ce schéma et son banc ont été retirés.
La différence ne prétend pas à une équivalence des contrats : les garanties
RPC et plusieurs capacités décrites ci-dessous ont changé.

L’audit **réel** THP2 mesure 1 566 560 839 octets sur 48 h, signatures retirées.
Projection linéaire, **pas mesure sur 30 jours** : **23,50 Go**, plus zéro copie
API. Les signatures récentes, les journaux live/scellés de 48 h, les temporaires,
les logs et les sauvegardes restent à ajouter. Le total réel sur Contabo n’a
pas été mesuré dans cette PR. Une ancienne base gardée pour rollback conserve
son coût disque tant qu’un opérateur ne la supprime pas.

## Index `wallet_trades`

`wallet_days` ne donne que les blocs où un wallet apparaît : une page devait
décoder tous ces blocs, et un bot actif sur des centaines de tokens dépassait
`query_work_limit`. La table `wallet_trades` de `index.sqlite` donne
directement l'ordre et les filtres de la page :

```sql
wallet_trades(wallet, hour, line, op, ts, side, blk, pos, PRIMARY KEY(wallet,hour,line,op)) WITHOUT ROWID
wallet_trades_hours(hour PRIMARY KEY)  -- heures indexées
```

`wallet` vient de `keys`, `line` est la ligne fournisseur, `op` l'index dans le
breakdown, `ts` le décalage en ms dans l'heure, `side` 0 achat, 1 vente,
2 opération achat/vente rejetée par la normalisation, et `(blk, pos)` la position
de la ligne. Prix, signature et autres champs texte restent dans les blocs. Une
page ne décode que les blocs de ses lignes, chacun une seule fois, dans l'ordre
(heure, bloc). Le JSON, les identifiants, les curseurs v2 et la couverture sont
inchangés.

Écriture : `build` et `append_hour` (scellement live, import d'archive,
réparation) remplissent la table dans la transaction de `hours`, `token_days`
et `wallet_days`. `remove_hours` et la rétention (`prune_days`) suppriment les
lignes par wallet de `wallet_days`, dans leur transaction. La lecture n'utilise
la table que si toutes les heures stockées sont dans `wallet_trades_hours`.
Sinon elle garde l'ancien parcours des blocs.

Une seule différence de sens : `normalizationSkipped` d'une page wallet ne
compte plus que les opérations rejetées **de ce wallet**, entre le curseur et la
fin de la page. L'ancien parcours comptait aussi les lignes rejetées d'autres
traders présentes dans les mêmes blocs, et toute l'heure d'arrêt. Sur les
fixtures, toutes les pages sont identiques champ par champ (`tests/wallet_trades.rs`).

Migration d'une base existante : `history2 index-wallet-trades OUT
[--max-hours N]`. Les heures sont traitées de la plus récente à la plus ancienne,
une transaction `IMMEDIATE` par heure. Les heures déjà indexées sont sautées, si
bien que la commande est idempotente et reprenable. Une heure réparée ou purgée
pendant sa lecture est laissée au writer, qui l'indexe lui-même.

Mesures (`thp2_service_storage NEW_DIR 200000 1 2`, un bot de 100 000 trades
sur les 666 mints de l'heure, synthétique, machine de développement, meilleur de 5) :

| Mesure | blocs 512 lignes (banc) | blocs 2048 (défaut prod) |
| --- | ---: | ---: |
| Table seule | 25,50 o/trade | 24,94 o/trade |
| THP2 total sans signatures | 32,82 → 55,13 o/op | 53,62 o/op |
| Migration, 200 000 trades | 3,9 à 4,0 s | 4,0 à 4,1 s |
| Page 200, table / ancien parcours | 285 ms (131 blocs) / 1 704 ms (362) | 567 ms (75) / 1 698 ms (103) |
| Page 1000, table / ancien parcours | 676 ms (316 blocs) / 1 740 ms (362) | 743 ms (96) / 1 731 ms (103) |

Sans bot (`… 200000 1`), le total passe de 32,82 à 59,38 o/op. Le coût d'une
page est désormais borné par le nombre de blocs **distincts** de la page, au plus
`limit`, et non plus par l'activité totale du wallet. Il reste dominé par le
décodage, environ 2 ms par bloc de 512 lignes et 7,5 ms par bloc de 2048. Une page
de 1000 trades répartis sur 1000 blocs distincts approcherait donc la limite de
5 s avec des blocs de 2048. Projection, pas mesure : environ 18 Go de table pour les
~730 M d'opérations de 30 jours estimées depuis l'audit réel, et quelques heures
de migration à ~50 000 trades/s.

## Vérifications et limites

Les tests Rust couvrent les lectures THP2, montants, prix, pagination fournisseur,
wallets, retrait des signatures, réparations et curseurs, couvertures, refus
d’un format futur, absence d’écriture, trames partielles, reprise, garanties
de signaux et arrêt réel du processus. Les tests Phoenix couvrent le contrat
2, le refus de 1 et la resynchronisation du flux, en plus des tests existants.

Les limites fonctionnelles sont explicites dans [API.md](API.md) et
[CONTRACT.md](CONTRACT.md) :

1. Les historiques HTTP attendent le scellement horaire. Le live est disponible
   par WebSocket ; il n’est pas encore dans les index historiques.
2. Le cumul depuis création n’est plus durable. La création purgée retire sa
   garantie historique. Un redémarrage retire les garanties live des tokens
   déjà créés ; leurs futurs franchissements ne sont pas garantis. Un seuil
   ciblé déjà atteint dans un historique scellé complet peut encore déclencher
   immédiatement lors de l’abonnement.
3. Le tampon live peut perdre des événements si la gateway reste trop longtemps
   en retard. Les trades et signaux manqués ne sont pas rejoués. Le plafond de
   cumuls mémoire entraîne leur réinitialisation, sans arrêt des trades.
4. La recherche USD n’est plus disponible. Pour une devise inconnue, les volumes
   utilisent l’échelle 18 et les cumuls historiques ne sont pas déclarés
   complets pour les signaux.
5. Aucun débit ni objectif de latence n’est validé sur Contabo. Les requêtes
   parcourant trop de blocs répondent `429 query_work_limit`. Les instantanés
   SQLite DELETE peuvent retarder les commits du collecteur jusqu’à leur fin.
6. La compatibilité de déploiement requiert Rust et Phoenix du contrat 2. Les
   anciens clients doivent accepter les signatures nulles, le nouvel ordre,
   les nouveaux curseurs et les limites de cumul. Pas de façade prétendant
   servir encore le contrat canonique 1.

Le contrôle a posteriori `history2 compare-archive` et les réparations du
collecteur restent disponibles. Les outils RPC autonomes du dépôt, utilisés
pour les audits et tests du décodeur, ne font pas partie de `token-api`.
