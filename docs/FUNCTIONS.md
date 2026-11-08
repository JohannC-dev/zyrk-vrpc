# Fonctions client hébergées

Le client déploie du TypeScript et ses dépendances JavaScript compatibles. Ses
fonctions définissent les analyses, simulations, optimisations et enchaînements.
Le service ne fournit pas de simulateur et ne passe aucun ordre.

Le SDK client s'appelle `@johannc-dev/zyrk` et fournit la commande `zyrk`.
Il se trouve dans `functions-runtime/sdk/`. Le package parent
`@johannc-dev/zyrk-runtime` est privé et refuse `npm pack` : il contient le
moteur, SQLite, les workers et le sandbox QuickJS, qui restent sur le serveur.
Les deux packages restent marqués `private` ; aucune publication npm n'est activée.
Le nom npm `zyrk` est déjà utilisé par un autre projet. Le scope retenu reprend
le pseudo GitHub du dépôt ; il devra appartenir au compte npm de publication.

## Parcours développeur

Node 24 est requis pour le CLI et le service. Depuis `functions-runtime/` :

```sh
npm ci --ignore-scripts
npm run build
node sdk/dist/cli.js build examples/wallet-analysis.ts
export TH_API_URL=https://api.example.com
export TH_API_KEY=thk_...
node sdk/dist/cli.js deploy wallet-analysis examples/wallet-analysis.ts
node sdk/dist/cli.js start wallet-analysis analyzeWallet '{"wallet":"<adresse>","sinceMs":0,"untilMs":60000}'
node sdk/dist/cli.js result <execution-id>
node sdk/dist/cli.js ack <execution-id>
```

Le CLI vérifie les types avec les bibliothèques ES2022 et regroupe les dépendances
avec esbuild. Il n'exécute pas le programme. Au déploiement, le service vérifie
son initialisation et ses fonctions dans le vrai runtime isolé avant de l'activer.
Il reçoit uniquement le bundle JavaScript ; il n'installe aucun paquet npm et
n'exécute aucun script de construction fourni par un client. Les dépendances
sont préparées sur la machine du développeur. Pour un projet séparé, installer
l'archive produite par `npm pack --workspace sdk` et déclarer `"type": "module"`
dans `package.json`. Cette archive contient uniquement les modules clients et
les contrats d'API. Leur JavaScript reste lisible pour leurs utilisateurs ; le
code serveur n'est pas livré. Aucun source map ni source TypeScript n'est inclus.

Les API Node, modules natifs, DOM, timers JavaScript et services externes ne sont
pas disponibles dans les fonctions. Les bibliothèques JS pures compatibles avec
QuickJS sont acceptées. Des branches de code ou dépendances peuvent néanmoins
échouer sur les données réelles : le précontrôle ne prouve pas tous les chemins
d'exécution. Le chargement d'un module ne doit effectuer aucun appel SDK.

`FunctionsClient` s'importe depuis `@johannc-dev/zyrk/client` et expose
`deploy`, `start`, `execution`, `wait`, `run`, `cancel`, `acknowledge` et `pause`.
`run` combine lancement et attente. `start` retourne l'identifiant permettant de
reprendre la récupération après coupure ; fournir un `requestId` stable pour
réessayer un lancement HTTP sans créer un deuxième calcul. Ces identifiants sont
retenus 24 heures. L'abandon de `wait` n'annule pas le calcul. `acknowledge` est
explicite : le client le fait après avoir sauvegardé son résultat.

## Programme et SDK

```ts
import { defineProgram } from "@johannc-dev/zyrk";

export default defineProgram({
  stateVersion: 0,
  functions: {
    async analyze(ctx, args) {
      return ctx.jobs.start({
        function: "analyzeWallet", args, onComplete: "completed",
      });
    },
    async analyzeWallet(ctx, args) {
      // Valider args, lire les pages et exécuter ici sa propre logique.
      return { args };
    },
    async completed(ctx, args) {
      return args;
    },
  },
});
```

`functions-runtime/examples/wallet-analysis.ts` est un exemple exécutable avec
une dépendance npm, pagination des achats **et ventes**, déclenchement par
volume, fonction enfant et traitement de fin. Il compte les opérations ; ce
n'est ni un moteur de backtest ni une recommandation de stratégie.

Le contexte fournit :

| API | Comportement |
| --- | --- |
| `ctx.data.query(query)` | Lecture Rust par token, wallet, cumul ou recherche de volume ; réponse JSON avec couverture et curseur. |
| `ctx.data.pages(query)` | Parcourt les pages sans les accumuler ; le programme doit aussi éviter de les conserver. |
| `ctx.invoke(name, args)` | Appel d'une autre fonction dans la même tentative, le même état et le même budget. |
| `ctx.jobs.start({function, args, onComplete?})` | Prépare un calcul enfant ; retourne son identifiant. Il devient exécutable après la réussite du parent. |
| `ctx.jobs.result(id)` | Lit l'état et le résultat d'une exécution du même compte, jusqu'à expiration ou acquittement. |
| `ctx.jobs.continue(args)` | Prépare une reprise de la même fonction avec un petit état, la même version et le même budget cumulé. |
| `ctx.state.get/set/delete` | Petit état JSON privé au programme, conservé entre événements et redémarrages. |
| `ctx.subscriptions.set/remove` | Ajoute, remplace ou supprime un abonnement persistant. |
| `ctx.log(value)` | Ajoute un diagnostic JSON au résultat de l'exécution, compris dans le plafond de sortie. |
| `ctx.emit(value)` | Publie immédiatement un événement privé, compris dans le plafond de sortie. |

Une fonction doit attendre ses appels SDK. Les effets sur l'état, les abonnements
et les calculs enfants sont validés ensemble avec le résultat. En cas d'échec,
rien de ce groupe n'est appliqué. Les lectures déjà effectuées restent mesurées.
Un appel enfant asynchrone ne peut pas être attendu dans le parent : utiliser
`ctx.invoke` pour un résultat immédiat, ou `onComplete` pour traiter son résultat
après publication. La notification de fin contient `executionId` et `status` ;
le code peut décider de lire le résultat, modifier son état ou lancer un calcul.

`ctx.emit` publie un événement **provisoire** : il peut être reçu avant un échec
ultérieur ou une nouvelle tentative. Il ne fait pas partie de la transaction des
effets. Le consommateur distingue les tentatives et attend le statut final avant
de considérer un résultat comme validé.

Les formes de lecture SDK sont `tokenOperations`, `walletOperations`,
`walletBuys`, `tokenTotals` et `volumeSearch`. Elles reprennent les paramètres
de l'API existante. Les fenêtres, curseurs, plafonds de page et refus de couverture
incomplète sont appliqués par Rust. Les prix fournisseur restent non validés et
ne deviennent pas des prix d'exécution du fait de ce runtime.

Comme l'API publique, ces lectures incluent l'heure ouverte : une fonction
déclenchée par un signal peut lire tout de suite les trades récents du token et
l'historique de ses wallets, sans attendre le scellement. `coverage.liveUntilMs`
borne ce qui est lisible, et `coverage.provisional` signale des heures non
scellées encore révisables. Une reprise qui garde `sinceMs`/`untilMs` et le
curseur reste cohérente après le scellement. Après une réparation, elle reçoit
`cursor_expired` et doit recommencer le parcours. Les trames du journal
décodées comptent dans la même limite de travail (`history_work_limit`) que
les blocs scellés, sans instruction SQLite supplémentaire.

## Historiques longs et mémoire

Une position ouverte pendant 24 heures de marché n'exige pas 24 heures de
calcul. Son coût dépend des opérations parcourues et du simulateur. Le client
lit une page, met à jour sa position, puis libère la page. Si aucun TP ou SL
n'est atteint, il poursuit avec le curseur suivant. Il conserve la position et
les compteurs utiles, pas toutes les opérations déjà traitées.

Pour partager la capacité entre programmes, il peut terminer un morceau avec
`return ctx.jobs.continue({ ...position, cursor, sinceMs, untilMs })`.
La reprise devient exécutable après validation du morceau précédent. Les bornes
historiques doivent rester fixes. Le processus suivant repart avec ces arguments
et la même version de code ; le tas JavaScript du précédent est libéré.
Le SDK `wait` suit les identifiants `nextExecutionId` jusqu'au résultat final.
Annuler ou acquitter depuis l'identifiant d'origine suit également ces reprises.
`onComplete` n'est appelé qu'à la fin de la chaîne.

Les reprises, enfants et nouvelles tentatives partagent un identifiant `workflow`
et des compteurs persistants : temps interpréteur, données reçues,
tentatives et sorties. Découper le calcul ne remet pas ces compteurs à zéro.
Un dépassement arrête le calcul avec une erreur `limit`, sans nouvelle tentative
automatique ni résultat présenté comme complet. Les fonctions démarrées par de
nouveaux événements ont leur propre budget.

Les lectures des fonctions suivent les mêmes règles que l'API HTTP : Rust arrête
une requête après 5 secondes ou 4 096 blocs décodés, et répond `429`. Le runtime
la remonte comme `history_work_limit`. Cette erreur concerne une seule lecture
et n'arrête pas l'exécution : dans le code invité, l'appel SDK (`ctx.data.query`,
l'itérateur `ctx.data.pages`, etc.) rejette avec une `Error` dont `code` vaut
`"history_work_limit"` et dont `message` explique quoi faire. Toutes les erreurs
SDK portent ce `code` ; c'est lui qu'il faut tester, pas `message`. La fonction peut l'attraper pour réduire sa fenêtre ou
sauter ce wallet/token :

```js
try {
  for await (const page of ctx.data.pages(query)) { /* ... */ }
} catch (e) {
  if (e.code !== "history_work_limit") throw e;
  // réessayer avec une fenêtre plus courte, ou passer au suivant
}
```

Non attrapée, elle fait échouer l'exécution avec `kind: "limit"` et
`code: "history_work_limit"`. Les budgets cumulés (lectures, appels RPC, CPU, mémoire, budget du
workflow…) restent terminaux et ne sont pas rattrapables.

L'exemple wallet traite une page par reprise et ne conserve que le curseur et
deux compteurs. Le runtime ne transforme pas automatiquement un simulateur qui
accumule les données ou répète des scans. Pour tester de nombreux couples TP/SL,
le client peut mettre à jour plusieurs positions lors d'un même parcours, en
bornant leur nombre, plutôt que relire l'historique pour chaque couple.

## Flux privé des exécutions

Le client peut suivre ses analyses, calculs et événements `ctx.emit` via le
canal Phoenix `functions` sur `/v1/stream`. Le compte vient de la clé API ; aucun
paramètre client ne permet de choisir un autre compte. Avec le SDK :

```ts
import { subscribeFunctions } from "@johannc-dev/zyrk/stream";

const stream = subscribeFunctions({
  url: "https://api.example.com",
  apiKey,
  afterSeq: savedCursor,
  onEvent(event) {
    consume(event); // seq, workflow, executionId, attempt, kind, data
    saveCursor(event.seq);
  },
  onGap(gap) { refreshExecutions(gap); },
  onError(error) { reportConnectionError(error); },
});
// stream.close() ferme seulement l'abonnement, pas les calculs.
```

Les fonctions de traitement de cet exemple appartiennent à l'application cliente.
Sans curseur, l'abonnement commence à la tête actuelle. Les reconnexions
reprennent au dernier curseur traité ; la rétention est de 15 minutes et le
rattrapage de 1 000 événements au maximum. Au-delà, un `gap` impose de relire les
statuts accessibles par HTTP. Les événements comportent une séquence pour la
déduplication et le numéro de tentative pour distinguer les émissions provisoires.
Le traitement `onEvent` est synchrone ; une application qui sauvegarde de façon
asynchrone doit gérer son propre curseur durable après cette sauvegarde.

Le flux reçoit les changements de statut et les résultats disponibles. Recevoir
un événement ne vaut pas acquittement. L'acquittement ou l'expiration retire aussi
les payloads rejouables associés. Une connexion lente est fermée lorsque sa file
de transport dépasse la borne ; le client reprend par curseur. Le flag du compte
est revérifié pendant l'abonnement.

## Événements et reprise

Une analyse active est un ensemble d'abonnements persistants. Aucune boucle
utilisateur ne tourne en permanence. Sources initiales :

- `trade` : tous les trades publiés, ou filtrés par mint et/ou wallet ;
- `volume` : franchissement d'un seuil brut par mint, avec quote optionnelle,
  seulement lorsque la couverture depuis création et l'éligibilité live sont garanties ;
- `priceVariation` : signal de variation de prix en direct, avec les mêmes
  règles que le canal WebSocket `signals` (voir ci-dessous) ;
- `interval` : appel périodique, au minimum une seconde.

Un programme peut calculer ses propres conditions à partir de ces événements et
des lectures historiques. Il peut déclarer ses abonnements au déploiement ou
les modifier depuis ses fonctions. Un abonnement contient `function`, `trigger`,
`recovery: "latest" | "replay"` et `maxReplayEvents`. Le runtime plafonne le
rattrapage à 1 000 publications. `latest` reprend au présent après une interruption
de polling supérieure à cinq secondes. Les nouveaux abonnements commencent à
la tête actuelle. Un déploiement conserve les curseurs des noms déjà présents.

Le handler reçoit `{kind: "events", subscription, events: [...]}`. Les livraisons
sont groupées, actuellement par 32 publications au maximum, et un abonnement
n'a qu'une livraison en attente à la fois. Cela applique une contre-pression sans
faire grossir indéfiniment la file. Les publications filtrées font avancer le
curseur. Une rétention dépassée, un saut de publication, un recul de la source ou
un rattrapage tronqué produisent un événement `gap` explicite dans ce même lot.
Le curseur et le travail correspondant sont enregistrés dans une transaction.

### Signaux de prix

```ts
subscriptions: {
  pumps: {
    function: "onPrice",
    trigger: { kind: "priceVariation", mode: "rise", factor: 2, durationMs: 30000 },
    recovery: "replay",
  },
},
```

Ajouter `mint` pour une règle limitée à un token ; sans `mint`, la règle est
globale. `mode`, `factor` (2 à 11) et `durationMs` (15 000 à 3 600 000) ont la
sémantique décrite dans [les signaux en direct](PRICE_SIGNALS_LIVE.md) : prix
moyen d'exécution observé, opérations cotées en SOL d'au moins 0,001 SOL.

Le runtime détient lui-même le bail Rust de chaque abonnement actif et le
renouvelle toutes les 20 s ; un programme en pause, un compte désactivé ou un
abonnement retiré libère son bail. Le handler reçoit dans `events` :

- `{kind: "priceVariation", signal}` : la notification Rust (`series`, `rule`,
  `legs`, `observedAtMs`, `publishSeq`…). Les signaux révoqués ne sont pas livrés ;
- `{kind: "priceStatus", status}` : changement d'état de la règle
  (`warming_up`, `ready`, `capacity_limited`), ou `unavailable` avec sa `reason`
  si le bail est refusé ou perdu ;
- `{kind: "gap", reason: "price_coverage", mint, coverageSinceMs, cause}` :
  la couverture d'un token concerné par la règle a été réinitialisée ;
- `{kind: "gap", reason: "source_reset" | "lease_recovery" | …}` : un redémarrage
  du moteur Rust ou un bail réacquis (par exemple après un redémarrage du
  runtime) a pu faire perdre des signaux. Aucun replay n'est promis.
  `lease_recovery` est conservateur : après un redémarrage du runtime, chaque
  abonnement existant le reçoit, même si son bail Rust (60 s) n'avait pas expiré,
  car Rust n'indique pas si le bail existait déjà.

Le tampon Rust est volatil : son curseur est lié à une instance. Le rattrapage
reste borné par `maxReplayEvents` et la rétention du tampon. Un compte dispose
au plus de 8 abonnements de prix actifs, car les règles et baux Rust sont
partagés avec les clients WebSocket ; les suivants reçoivent un statut
`unavailable` avec `reason: "price_subscription_limit"`.

Une erreur déterministe met l'abonnement concerné en pause. Son état est visible
dans `inspect`; redéployer ou remplacer cet abonnement le réactive. `pause` sur
un programme arrête les nouvelles livraisons ; ses calculs déjà lancés continuent.

## Versions, état et erreurs

Le SHA-256 du bundle identifie sa version immuable. Chaque exécution et ses
enfants utilisent la version du lancement. Les nouveaux appels et événements
utilisent la version active après un déploiement réussi.

L'état est partagé entre les versions d'un programme. Les exécutions d'un même
programme sont sérialisées pour éviter les mises à jour perdues. Une modification
de `stateVersion` exige une fonction `migration` qui reçoit `{from, to, state}`
et retourne le nouvel objet d'état. Elle n'a aucun accès SDK. Une migration
incompatible attend un programme sans travaux actifs, ou exige `--force`.
Un déploiement forcé annule les anciennes exécutions avant activation. Les
validations restent obligatoires. Les anciens handlers peuvent terminer sous
un déploiement compatible, mais ne peuvent plus modifier les abonnements d'une
nouvelle version.

Le diagnostic distingue `program`, `limit`, `infrastructure` et `permission`.
Les pannes transitoires sont réessayées deux fois, soit trois tentatives au total.
Les erreurs client, dépassements techniques et révocations ne sont pas réessayés.
Un redémarrage retrouve les tentatives interrompues dans SQLite. Une simple
déconnexion HTTP ne les interrompt pas. Il n'y a pas de sauvegarde au milieu du
JavaScript : une nouvelle tentative recommence depuis le début, sans conserver
les modifications non validées de la précédente.

## Isolation et limites techniques

Le code client s'exécute dans QuickJS compilé en WebAssembly, dans un processus
Node distinct par tentative. Le guest ne reçoit aucun objet Node, secret,
chemin de fichier ni adresse de service interne. Les échanges SDK sont des
messages JSON validés par le processus superviseur. Un contexte n'est jamais
réutilisé entre clients. Le Docker Compose réduit en plus les capacités Linux,
limite mémoire/CPU/processus et rend le système de fichiers de l'image immuable.
Le réseau du service superviseur reste privé et permet seulement ses intégrations
opérationnelles ; l'absence de réseau utilisateur est imposée par le guest WASM.

Ces protections ne remplacent pas un audit indépendant du runtime et de sa
configuration de déploiement. Le débit réel et l'équité sous saturation n'ont
pas été validés en production. Un seul processus superviseur doit posséder une
base SQLite : ne pas démarrer plusieurs réplicas sur le même volume.

Valeurs techniques initiales, centralisées dans `src/protocol.ts` :

| Ressource | Limite initiale |
| --- | --- |
| Bundle | 1 MiB |
| Entrées d'un appel explicite | 32 KiB |
| Résultats + logs + événements client | 64 KiB cumulés par workflow, avec provision pour les enveloppes `emit` |
| État persistant | 64 KiB par programme |
| Mémoire QuickJS | 64 MiB |
| Mémoire résidente du processus | 256 MiB, contrôlés toutes les 50 ms sous Linux |
| Exécution | 10 s de temps dans l'interpréteur, 60 s de durée totale |
| Rétention des résultats | 15 minutes, ou jusqu'à acquittement |
| Lectures SDK | 256 MiB reçus de Rust par tentative |
| Réponse SDK | 2 MiB par page ; 4 appels SDK simultanés au maximum |
| Budget cumulé du workflow | 1 GiB reçu, 60 s dans l'interpréteur, 256 tentatives |
| Appels SDK | 10 000 par tentative |
| Concurrence | 4 exécutions ou validations globales, une exécution par programme |
| File | 1 000 travaux actifs |
| Fonctions enfants | 32 par appel, profondeur 16 |
| Abonnements | 64 par programme, dont 8 abonnements de prix par compte |
| Code stocké | 32 programmes et 32 MiB de code par compte |

Les plafonds sont des garde-fous initiaux, pas des objectifs de performance ni
des offres commerciales. Aucun crédit, tarif ni enveloppe de consommation n'est
appliqué. `GET /v1/functions/measurements` donne les tentatives, le temps mesuré
dans l'interpréteur, la durée, les octets reçus de Rust et les sorties par jour.
Les octets lus sont ceux des réponses Rust, **pas** les octets disque parcourus.
Le temps de l'interpréteur est une mesure de durée écoulée pendant son exécution,
pas un compteur CPU fourni par le noyau. Un processus tué avant son rapport peut
ne pas fournir cette mesure ; sa durée reste connue.
La réservation du budget interpréteur est conservée en l'absence de rapport.
`usage.peakMemoryBytes` mesure le pic RSS de l'ensemble du processus worker.
Le contrôle RSS est périodique et peut laisser passer un pic bref. Le plafond
du guest et celui du conteneur complètent ce contrôle ; il ne s'agit pas d'une
garantie qu'aucun processus du service ne peut jamais subir un OOM.

L'expiration et l'acquittement retirent le résultat, les logs et les entrées des
enregistrements accessibles. Les métadonnées d'exécution restent 24 heures ; les
compteurs journaliers n'incluent pas de payload utilisateur. SQLite utilise
`secure_delete`, mais cette suppression logique ne garantit pas l'effacement
immédiat des anciennes pages WAL ou sauvegardes. Les versions encore référencées
par un calcul sont conservées ; les autres sont nettoyées lors des déploiements,
en gardant au moins les trois dernières.

## Exploitation

1. Déployer les champs/mutations Convex, puis Phoenix et le runtime.
2. Configurer un secret distinct `FUNCTIONS_TOKEN` d'au moins 32 octets dans
   Phoenix et le runtime. Configurer `FUNCTIONS_URL` dans Phoenix, `GATEWAY_URL`
   et `RUST_API_URL` dans le runtime, ainsi que son `INTERNAL_TOKEN` Rust.
3. Garder le port 8790 privé. Utiliser un volume persistant pour `FUNCTIONS_DB`.
   `deploy/functions.compose.yml` fournit les restrictions et le volume.
4. Activer « Fonctions hébergées » pour le compte dans l'administration.

Le flag est désactivé par défaut. Phoenix dérive l'identité du compte de la clé
API et remplace les en-têtes fournis par le client. Les jobs et abonnements
revérifient ensuite l'autorisation auprès du cache Phoenix ; un cache périmé
refuse l'accès. Un compte sans aucune clé active ne continue pas ses analyses.
Les plafonds HTTP existants de la gateway continuent de s'appliquer aux appels
de gestion, séparément de la mesure du calcul.

La CI teste le runtime et produit son image sur main. L'activation et le
déploiement du nouveau service ne sont pas ajoutés au déploiement automatique
des services existants. Aucun secret ni feature flag de production n'est modifié.

## Vérifications

```sh
cd functions-runtime
npm ci --ignore-scripts
npm test
npm run test:package
```

Les tests exécutent le vrai guest QuickJS et SQLite : absence d'API hôte, boucles
infinies, sortie excessive, précontrôle, déploiement HTTP, état atomique, fonctions
enfants, notifications de fin, isolation des comptes, révocation, migration,
versions, reprise, curseurs, plafond de rattrapage et suppression des résultats.
Ils couvrent aussi un SL atteint sur la dernière page après 24 heures de marché,
les budgets communs aux reprises, les dépassements mémoire et le flux privé.
Les accès aux données utilisent des fixtures ; les requêtes wallet et la borne
de rétention sont aussi testées sur la base Rust réelle par `tests/serve.rs`, ainsi
qu'une interruption de scan SQL malgré un petit résultat. Ce sont des tests de
comportement, pas des mesures de capacité sur 24 heures de données réelles.

Le test de packaging inspecte la liste exacte des fichiers de l'archive, l'installe
dans un projet isolé, vérifie les imports et les types, puis compile un programme
et vérifie son déploiement HTTP authentifié. Il valide aussi le bundle produit
dans le sandbox serveur. Ce contrôle s'exécute en CI pour empêcher l'inclusion
accidentelle du moteur dans un paquet client.

## Changements de l'API avec funrun v2 (SDK 0.2)

Le service `funrun` (`crates/funrun`) remplace `functions-runtime` au
basculement. Les routes, le jeton superviseur `FUNCTIONS_TOKEN`, l'en-tête
`x-functions-account`, les statuts HTTP et la forme des erreurs
(`{error: {kind, code, message}}`, `{error: "invalid_request", message}`)
restent identiques : le contrôleur et le canal `functions` de Phoenix ne
changent pas. Seuls ces points évoluent :

- **`usage` d'une exécution** : `querySteps` disparaît ; `readCalls` (nombre
  d'heures lues) apparaît ; `readBytes` compte les octets des colonnes lues
  dans THP2, et non plus les octets JSON reçus de Rust ; `rpcCalls` compte les appels
  SDK qui passent par le superviseur (les lectures d'historique n'en font plus
  partie) ; `peakMemoryBytes` est le pic du tas V8 de l'exécution, et non plus
  le pic RSS du processus.
- **`GET /v1/programs/{nom}`** ajoute `stateBytes` (taille de l'état).
- **`GET /health/ready`** est ajouté (sans jeton, comme `/health/live`).
- **`ctx.jobs.wait(ids, {timeoutMs})`** est nouveau. Il libère tout de suite
  les enfants démarrés par l'appel, puis renvoie leurs enregistrements dans
  l'ordre demandé, en suivant les `continue`. Au délai (par défaut : le temps
  total restant), il renvoie l'état du moment. Au plus 7 exécutions d'un compte
  attendent à la fois ; au-delà : code `job_wait_limit`, rattrapable.
- **Parallélisme** : jusqu'à 8 exécutions par compte en même temps, y compris
  d'un même programme. Les exécutions d'un programme ne sont plus sérialisées :
  une exécution réussie écrit seulement les clés d'état qu'elle a modifiées (la
  dernière validation gagne pour une clé) ; une exécution qui échoue n'écrit
  rien.
- **Limites** : état de 32 MiB par programme et 1 MiB par valeur (codes
  `state_too_large`, `state_value_too_large`) ; file de 1 000 travaux actifs
  **par compte** au lieu de 1 000 au total.
- **Identifiants des enfants** : ils incluent le numéro de tentative
  (`sha256(parent:child:{tentative}:{n})`). Les identifiants restent opaques.
- **Nouveaux codes d'échec** : `sandbox_crashed`, `sandbox_killed`,
  `sandbox_start_failed`, `sandbox_capacity` (infrastructure, réessayés),
  `invalid_program`, `invalid_manifest` (programme). `page_memory_limit`,
  `concurrent_read_limit` et `worker_exited` disparaissent ; les erreurs de
  lecture viennent du sandbox (`invalid_window`, `partial_coverage`,
  `history_preparing`, `storage_busy`, `history_unavailable`).
- **Mémoire** : le plafond RSS s'applique au processus du compte (2 GiB). Le
  dépasser arrête ce processus : toutes les exécutions du compte en cours
  échouent avec `process_memory_limit` (infrastructure) et sont réessayées.
- **Signaux de prix** : les baux sont enregistrés en base. Après un
  redémarrage du service, un bail encore valide ne produit plus de `gap`
  `lease_recovery`.
