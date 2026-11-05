# Données nécessaires pour tester une entrée puis un TP/SL

Le besoin est de disposer de plusieurs semaines déjà écoulées, consultables par
mint, pour positionner une entrée hypothétique après un événement et étudier une
sortie TP/SL. Le calcul de simulation n'est pas implémenté dans cette étape.

## Choix de granularité

Conserver les événements individuels et l'état économique des pools. Les bougies
sont une vue dérivée pour l'affichage. Une bougie ne permet pas de savoir si le
TP a précédé le SL lorsqu'elle contient les deux franchissements. Le prix moyen
d'un trade historique ne donne pas non plus le prix d'une opération d'un autre
montant exécutée après ce trade.

Un mint identifie le token ; l'entrée aura aussi besoin d'un repère, par exemple
sa création, une transaction observée ou un instant choisi. L'historique doit
permettre tous ces repères, sans choisir maintenant une stratégie d'entrée.

## Contrat de données à conserver

| Données | Utilité future |
| --- | --- |
| Slot, hash, index de transaction dans le bloc, chemin/ordre des instructions et événements, signature, statut | Rejouer l'ordre réel, exclure les échecs et distinguer plusieurs swaps d'une transaction. |
| Horodatage de chaîne et, s'il existe, horodatage de réception avec sa provenance | Définir un délai d'entrée sans confondre observation réseau et ordre de chaîne. |
| Mint, pool, programme, mint de cotation et décimales | Retrouver le bon marché et interpréter les montants, y compris une cotation autre que SOL. |
| Sens, quantités brutes base/quote, identité du trader lorsque disponible | Reconstituer les échanges et retrouver une transaction déclencheuse. |
| Réserves réelles et virtuelles pertinentes, avec mention explicite avant/après et frontière de transaction | Estimer ultérieurement l'exécution d'un montant donné et la liquidité disponible à la sortie. |
| Frais et paramètres applicables au moment considéré, version des programmes, particularités Token-2022 pertinentes | Éviter d'appliquer les conditions actuelles à une opération historique. |
| Créations, initialisations de pools, migrations, ajouts/retraits de liquidité et autres changements d'état affectant les coffres | Suivre la continuité du token et les changements de liquidité hors swaps. |
| Provenance, plages couvertes, trous, champs inconnus, ordre non établi | Rendre explicites les périodes où la simulation ne pourra pas être conclue. |

Les événements Pump.fun et PumpSwap n'emploient pas forcément la même convention
avant/après pour leurs réserves. Il faut conserver la convention d'origine et
vérifier la reconstruction de l'état à la frontière d'exécution ; ne pas renommer
tous les champs en « réserves après trade » par hypothèse.

Les paramètres d'une simulation, comme la taille de position, le délai, les
seuils et le budget de priority fee/tip, restent séparés des observations
historiques. Les frais d'une autre transaction ne sont pas automatiquement les
frais de notre opération hypothétique.

## Ce que signifie « juste après »

Une transaction externe ne peut pas s'insérer entre deux instructions d'une
même transaction. Le premier repère utilisable est donc après sa fin, avec un
délai d'inclusion à choisir ensuite. L'ordre historique seul ne garantit pas que
notre transaction aurait pu occuper la position suivante, notamment en présence
de bundles. La proximité de timestamps n'est pas une preuve de bundle.

Conserver les états permet de calculer des cotations hypothétiques sur la
trajectoire historique. Cela ne reconstitue pas exactement le monde qui aurait
existé si notre achat avait modifié le pool et les réactions des autres acteurs.
Cette hypothèse devra être explicite dans le futur moteur.

Les tokens sans activité après l'entrée, les pools vidés et les tokens devenus
inactifs doivent rester dans l'échantillon. On ne doit pas sélectionner seulement
les tokens encore visibles aujourd'hui. Un trou de données n'est pas une sortie
réussie ni une période de prix constant.

## Écart avec le prototype actuel

Le prototype conserve déjà les montants bruts, les identités ordonnées des trades,
les pools, les devises, les décimales et les hashes des blocs. Il ne conserve pas
encore les réserves des événements, leurs frais détaillés, les paramètres
historiques et les changements d'état hors trades. Sa table `trades` seule ne
satisfait donc pas ce contrat de simulation.

Les IDL présentes contiennent déjà des réserves et des frais dans `TradeEvent`,
`BuyEvent` et `SellEvent`. Ces champs sont actuellement perdus lors de la
normalisation. Le prochain travail d'acquisition doit les préserver, avant un
import massif. Il n'est pas nécessaire de construire le calcul TP/SL pour le faire.

## Vérification des sources, 4 novembre 2026

### SQD, piste prioritaire pour l'ordre exact

La [référence Solana](https://docs.sqd.dev/en/portal/solana/api) décrit un flux
finalisé filtrable par programme avec instructions et métadonnées. Un appel
effectué depuis cette machine a effectivement retourné le bloc historique
456631810, horodaté 1791935999, avec indices de transaction, chemins d'instruction,
données binaires, statut des appels et métadonnées de soldes token. Les bytes
d'événements permettront de conserver les champs que notre IDL sait lire.

Requête et réponse locales : `data/source-audit/sqd-request.json` et
`data/source-audit/sqd-456631810.jsonl`. La validation sur un bloc ne démontre
ni la couverture de trois semaines, ni le débit du rattrapage, ni la complétude
des changements de comptes hors appels Pump. Le filtre actuel est une sonde,
pas encore le contrat définitif d'un import.

La [page de tarification](https://docs.sqd.dev/en/portal/pricing) indique que la
facturation n'est pas encore active et publie des limites futures. Le débit et
les limites effectivement appliqués au portail partagé restent à vérifier avant
de lui confier tout le rattrapage. Aucun abonnement n'a été souscrit.

### PumpAPI Replay, archive gratuite mais ordre à compléter

La [documentation Replay](https://pumpapi.io/historical-replay) décrit des fichiers
horaires publics compressés. Le manifeste du 14 octobre a effectivement répondu,
ainsi qu'un préfixe de son premier fichier. Dans les 500 premières lignes extraites,
173 événements portent le périmètre `pump` ou `pump-amm`.

Cet échantillon contient des réserves, des paramètres de frais, des signatures
et des slots. Il ne contient aucun index de transaction dans le bloc. Le
`localTimestamp` est un temps de réception chez le fournisseur. Il ne sera pas
utilisé comme substitut à l'ordre de chaîne. Les quantités affichées en unités
décimales demandent aussi une validation de précision. Le préfixe a été coupé
volontairement ; ce n'est pas une heure complète ni une preuve de couverture.

Les échantillons et le manifeste sont dans `data/source-audit/pumpapi-*`.
Cette source peut servir à un prototype approximatif ou à un enrichissement,
mais n'est pas retenue seule pour garantir une entrée immédiatement après une
transaction précise.

### Sources non retenues seules à ce stade

[SolanaStreaming](https://solanastreaming.com/docs/archive) publie aussi des
archives, mais son [schéma de swaps](https://solanastreaming.com/docs/websocket-api/swapSubscribe)
ne garantit pas tout l'état et l'ordre nécessaires. Sa liquidité de cotation
documentée est celle de fin de transaction, avec des limites sur les réserves
virtuelles. Un historique de prix seul ne comble pas ces manques.

Des exports payants existent. Ils n'ont pas été achetés et aucun contact n'a été
envoyé. Le choix prioritaire reste une acquisition filtrée depuis les archives,
avec conservation des données utiles et index par token, sur cette machine.

## État du rattrapage

L'import de trois semaines n'est pas lancé. L'échéance de demain et l'objectif
de 30–40 Go ne sont pas encore validés. Le point acquis est l'accès réel à des
données anciennes filtrables, avec une source qui expose l'ordre nécessaire.
Il reste à valider les champs sur plusieurs cas, conserver les réserves et
paramètres, puis mesurer un lot représentatif avant d'estimer le rattrapage total.

### Mise à jour après audit PumpAPI

Le budget demandé est désormais **environ 30 Go**, index compris. Deux heures
complètes ont été traitées et la lecture par token a été vérifiée. Voir
l'[audit PumpAPI](audits/pumpapi/README.md) pour les tailles mesurées, les cas de
montants nets et les limites d'ordre. Le format expérimental testé dépasse encore
ce budget extrapolé à 21 jours. L'import massif reste non lancé.
