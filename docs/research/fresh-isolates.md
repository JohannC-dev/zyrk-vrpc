# Un isolate V8 neuf à chaque exécution ? (recherche, 2026-11-12)

> Copié de la branche `research/fresh-isolates` (5f6cc8d) : le code de
> recherche cité ici (`src/research.rs`, la feature `research-isolates`,
> `examples/fresh_isolates_bench.rs`) n'est pas sur cette branche. Ce qui en
> a été retenu (recyclage au-delà de 50 % du plafond, cache de code) est dans
> `crates/funrun-sandbox/src/headroom.rs` et `src/worker.rs`, mesuré par
> `examples/recycle_bench.rs` (README du sandbox, « Recycling »).

Branche `research/fresh-isolates`, depuis `origin/main` (ee9c615). Rien n'est
changé dans le produit : le code de recherche est derrière la feature Cargo
`research-isolates` (désactivée par défaut, jamais dans un build produit).

## La question

Aujourd'hui, chaque sandbox de compte garde 8 isolates V8, un par slot.
Chaque exécution reçoit un contexte neuf (les globals du client ne survivent
pas), mais l'isolate garde son tas mémoire et son code compilé. Un compte
chargé reste vers 1,9 Go sur ses 2 Gio. L'autre option : un isolate neuf par
exécution, démarré depuis un « snapshot » V8 (l'image mémoire du bootstrap
déjà exécuté, et peut-être aussi du bundle du programme), comme chez
Cloudflare Workers.

## En bref

1. **La mémoire baisse beaucoup.** Avec 8 slots occupés pendant 20 s, on
   passe de **1,95 Go** (isolates gardés, comme en prod) à **~0,33 Go**
   (isolate neuf à chaque fois).
2. **Le CPU augmente un peu.** Environ +1 ms par petite exécution, et +9 %
   sur un job moyen si on active l'option V8 `--always-sparkplug` (+45 %
   sans elle).
3. **Le snapshot qui contient le bundle du client est à écarter.** Une seule
   ligne de code client courante (`Error.stackTraceLimit = 3`, que fait par
   exemple la bibliothèque `effect`) fait planter tout le processus du compte
   à chaque exécution. En plus, le code de premier niveau du bundle
   (`Date.now()`, `Math.random()`) serait figé au moment du déploiement.
4. **Le meilleur compromis, c'est le recyclage.** On garde l'isolate, et on
   le jette après une exécution quand il retient plus de **32 Mio**, ou toutes
   les **10 exécutions**. Mémoire : **0,45–0,5 Go** au lieu de 1,95 Go, sans
   surcoût CPU mesurable (14,2 ms par exécution contre 15,0). C'est peu de
   code (~50 lignes).
5. **Ce que l'isolate gardé apporte vraiment est moins que prévu.** Le code
   optimisé par TurboFan n'est **déjà pas réutilisé** d'une exécution à
   l'autre : `scan` est recompilé par TurboFan 12 fois en 12 exécutions,
   même sur un isolate gardé. Ce qui sert, c'est le bytecode et le code
   « Sparkplug », gardés sur l'isolate.

**Recommandation : hybride.** On recycle l'isolate après l'exécution (après
`Done`, hors du CPU facturé) quand il retient plus de 32 Mio (tas utilisé,
déchets compris, plus les ArrayBuffers), avec un plafond de 20 exécutions.
Pas de snapshot pour l'instant. Si on veut un jour un isolate neuf à chaque
exécution, la seule variante sûre est `snap-boot`, avec les trois réglages
décrits plus bas.

## Comment j'ai mesuré

- `crates/funrun-sandbox/examples/fresh_isolates_bench.rs` (orchestrateur
  factice, sandbox réel en processus, 8 workers, historique en mémoire : un
  token de 4 h × 50 000 trades à prix aléatoire et 300 traders, plus un petit
  token de 300 trades), `src/research.rs` (stratégies), et les bundles
  produits par le vrai build du SDK (`bench/build-fresh.mjs`).
- Un processus enfant par couple (stratégie, charge). Les stratégies sont
  alternées à chaque tour, dans un ordre décalé d'un tour à l'autre. **Médiane
  de 5 tours** (3 pour les seuils de recyclage). Chaque tour fait 200
  démarrages, ou 300 petites exécutions, ou 12 jobs moyens, ou 3 workflows de
  32 enfants, ou 20 s avec 8 slots occupés.
- Chiffre principal : **temps CPU du thread** de l'exécution (`Usage.cpu_ms`
  + `read_ms`, l'horloge que facture le sandbox). La création de l'isolate y
  est comptée quand elle a lieu au début de l'exécution. Le « CPU processus
  par exécution » (getrusage) compte en plus ce qui se passe hors de
  l'exécution (destruction de l'isolate, pré-chauffage). Le temps réel n'est
  pas utilisé dans les comparaisons.
- rusty_v8 `v8 = 152.2.0` (Cargo.lock), avec les flags de prod
  (`--single-threaded --initial-heap-size=128 --min-semi-space-size=8`).
  Pas d'isolation OS dans le banc, ce qui ne change pas les coûts V8.
- La machine est partagée avec d'autres agents. La pression CPU
  (`/proc/pressure/cpu`, `some avg10`), relevée avant et après chaque enfant,
  est notée « PSI » à côté de chaque série. Les mémoires (RSS) ne dépendent
  pas de la charge ; les CPU par thread en dépendent peu ; les séries prises
  avec une PSI > 20 % sont signalées.

Les stratégies (`FUNRUN_RESEARCH_ISOLATES`) :

| Nom | Ce que c'est |
| --- | --- |
| `reused` | aujourd'hui : un isolate par slot, gardé |
| `fresh` | un isolate neuf à chaque exécution, sans snapshot (bootstrap compilé, bundle compilé avec le code cache du `Load`) |
| `snap-boot` | un isolate neuf à chaque exécution depuis un snapshot du bootstrap ; le bundle est compilé (avec un code cache fait pour ce snapshot) puis évalué, comme aujourd'hui |
| `snap-full` | un isolate neuf à chaque exécution depuis un snapshot du bootstrap **et** du bundle déjà évalué (un snapshot par version de programme, fait au `Load`) |
| `+prewarm` | l'isolate suivant est créé juste après `Done` (pendant le temps libre du slot) |
| `recycle-n:N` | isolate gardé, jeté après N exécutions |
| `recycle-mib:X` | isolate gardé, jeté après une exécution qui laisse plus de X Mio (tas utilisé, déchets compris, plus les ArrayBuffers) |
| `@flags` | options V8 en plus (`--always-sparkplug`, `--no-lazy-feedback-allocation`) |

## Chiffres

Tout est **mesuré** sauf mention « estimé ». CPU = médiane par exécution.

### Démarrer une exécution (programme qui ne fait rien)

PSI ≤ 5 % (matrice 2 ; la ligne `snap-full` vient de la matrice 1, PSI < 1 %).

| Bundle (taille) | reused | snap-boot | snap-full | fresh |
| --- | --- | --- | --- | --- |
| banc `fresh.js` (6,6 Ko) | **0,52 ms** | 1,31 ms | 1,26 ms | 2,07 ms |
| `volume-subscription` (3,4 Ko) | 0,63 ms | 1,52 ms | 1,40 ms | 2,45 ms |
| banc + une partie d'`effect` (235 Ko) | 1,54 ms | 3,70 ms | **plante** | 4,56 ms |
| banc + tout `effect`, minifié (872 Ko, le max du SDK est 1 Mio) | 15,1 ms | 17,8 ms | **plante** | 18,8 ms |

- Isolate neuf depuis le snapshot : **0,6–0,9 ms** de création, plus
  **0,43 ms** pour désérialiser le contexte. Destruction : 0,12–0,6 ms (après
  `Done`, donc hors du CPU facturé).
- Avec `+prewarm`, la création passe hors de l'exécution : le CPU facturé
  baisse (1,00 ms au lieu de 1,31), mais le CPU total du processus monte
  (1,94 ms). Le pré-chauffage cache le coût, il ne le supprime pas.
- Les gros bundles coûtent déjà cher aujourd'hui (15 ms par exécution pour
  872 Ko) : leur code de premier niveau est ré-exécuté dans chaque contexte.
  Seul `snap-full` éviterait ce coût, et c'est justement lui qui plante sur
  ces bundles.

### Le snapshot lui-même

- Taille : **460 Kio** (bootstrap seul), **470 Kio** avec le petit bundle du
  banc. On en garde une copie par processus, partagée par les 8 isolates.
  Pour `snap-full`, il en faut une par version de programme.
- Création au `Load` (au déploiement) : **11–14 ms** de CPU.
- Code cache du bundle fait dans un isolate du snapshot : 200 Ko en 34 ms
  pour 235 Ko de bundle ; 1,55 Mo en 71 ms pour 872 Ko. Le `Load` du gros
  bundle passe de ~90 ms à ~175 ms.
- Empreinte d'un isolate vivant issu du snapshot : **1,1 Mio de RSS**
  (0,5 Mio de tas). Les 8 slots coûtent donc ~9 Mio à vide. Le reste de
  l'image est désérialisé (copié) dans chaque isolate ; seul le tas en
  lecture seule de V8 est partagé.
- **Piège mesuré** : le code cache produit au `Load` dans un isolate
  ordinaire est **rejeté à 100 %** dans un isolate issu d'un snapshot
  (203/203 rejets) : V8 recompile alors tout le bundle à chaque exécution.
  Avec un code cache produit dans un isolate du même snapshot : 0 rejet, et
  le démarrage avec le bundle de 235 Ko passe de 11,3 à 3,3 ms. Les deux
  séries ont été prises à la suite, en dehors de la matrice (PSI non notée).
  `snap-boot` en a besoin.

### (a) Petit handler de livraison, ~1/s

`onTrade` (5 événements, un `state.get`, un `state.set`) et le vrai
`onVolume` de l'exemple du SDK (lit une heure d'un petit token). PSI < 1 %.

| | reused | snap-boot | snap-full | fresh |
| --- | --- | --- | --- | --- |
| `onTrade` | **0,63 ms** | 1,47 ms | 1,46 ms | 2,25 ms |
| `onVolume` (lecture d'historique) | **0,70 ms** | 1,89 ms | 2,64 ms (m1) | 2,74 ms |

Effet : environ **+1 ms de CPU par livraison**. À 1 livraison par seconde,
ça fait 0,1 % d'un cœur par abonnement (estimé). Le client verrait `cpu_ms`
passer de ~0,6 à ~1,5 ms par livraison, et une latence plus longue de 1 ms,
sauf avec `+prewarm`.

### (b) Job moyen (boucles sur les colonnes de 3 h, 150 000 lignes, 50–100 ms)

`scan` : VWAP, moyennes mobiles, drawdown, bougies d'une minute, traders
distincts. 12 exécutions à la suite. PSI < 2 %.

| | 1re exécution | les suivantes (médiane) |
| --- | --- | --- |
| reused | 103 ms | **58,8 ms** |
| snap-boot | 98 ms | 85,4 ms (+45 %) |
| fresh | 110 ms | 85,8 ms |
| snap-boot `--always-sparkplug` | 78 ms | **64,2 ms (+9 %)** |
| snap-full (m1) | 111 ms | 94,7 ms |
| snap-full `--always-sparkplug` (m1) | 84 ms | 63,1 ms |
| snap-full `--no-lazy-feedback-allocation` (m1) | 77 ms | 66,4 ms |
| reused `--always-sparkplug` (m1) | 86 ms | 66,8 ms (pire que reused seul) |

Ce que montre `--trace-opt` (12 exécutions de `scan`) :

- **reused** : 12 compilations TurboFan (164 ms au total, ~13,6 ms chacune),
  12 Maglev, 13 Maglev OSR, 13 désoptimisations ;
- **snap-full** : 12 TurboFan (150 ms), 12 Maglev, 24 Maglev OSR, 24
  désoptimisations.

Le code optimisé n'est donc **déjà pas gardé** d'un contexte à l'autre :
chaque contexte crée de nouvelles fonctions, avec de nouveaux vecteurs de
« feedback », et le code TurboFan y est rattaché. Ce que l'isolate gardé
apporte, c'est le bytecode et le code de base Sparkplug, attachés au code
source partagé : la fonction démarre plus vite dans un étage rapide. Les
deux options V8 rendent presque tout cet avantage à l'isolate neuf. Le
ramasse-miettes n'y est pour rien (`--trace-gc` : ~8 ms au total sur 12
exécutions, pareil dans les deux cas). Le `--no-lazy` et les « compile
hints » n'ont pas été essayés : `--always-sparkplug` suffit à refermer
l'écart.

Pour le client : un job moyen coûterait +5 ms de CPU (+9 %) avec l'option,
+27 ms (+45 %) sans.

### (c) Workflow qui lance des jobs en boucle (`ctx.jobs`)

`driver` : 4 tours × 8 enfants `scan` (1 h chacun), lancés un par un, puis
attendus. L'orchestrateur factice les exécute vraiment sur les autres slots.
Matrice 2, PSI < 1 %.

| | CPU d'un enfant | CPU du driver | RSS max |
| --- | --- | --- | --- |
| reused | 43,0 ms | 2–5 ms | **831 Mo** |
| snap-boot | 41,7 ms | 3–4 ms | **222 Mo** |
| fresh | 43,2 ms | — | 222 Mo |

Pas de différence de CPU mesurable : les enfants sont courts, et chacun
tombe sur un slot différent. La mémoire, elle, est divisée par ~4.

### Mémoire avec 8 slots occupés (20 s, puis 3 s au repos)

Mélange : un `scan` de 1–3 h qui garde chaque ligne en objet (comme beaucoup
de backtests), puis 5 `onTrade`, en boucle sur 8 flux. RSS au-delà de
l'historique en mémoire (constant), en Mo.

| Stratégie | RSS max | RSS après 3 s de repos | CPU processus / exéc. (PSI) |
| --- | --- | --- | --- |
| reused (aujourd'hui) | **1 949** | **1 934** | 15,0 ms (26 %) |
| recycle-mib:256 | 1 983 | 1 932 | 14,1 ms (17 %) |
| recycle-n:200 | 1 935 | 1 724 | 14,3 ms (8 %) |
| recycle-mib:128 | 1 261 | 1 144 | 14,7 ms (9 %) |
| recycle-n:50 | 1 084 | 1 010 | 14,6 ms (27 %) |
| recycle-mib:64 | 732 | 681 | 14,3 ms (27 %) |
| recycle-mib:32 | **512** | **460** | 14,2 ms (16 %) |
| recycle-n:10 | **452** | **429** | 14,2 ms (13 %) |
| snap-boot | 325 | 290 | 16,6 ms (24 %) |
| snap-full | 335 | 303 | 16,3 ms (24 %) |
| fresh | 332 | 305 | 17,5 ms (22 %) |

- La sortie « reused » **reproduit la prod** : 8 isolates qui gardent
  ~240 Mo chacun (tas grossi plus déchets), presque jusqu'au plafond de
  256 Mio par exécution. Rien ne baisse au repos, car il n'y a pas de GC
  entre les exécutions.
- Jeter un isolate ne rend pas la mémoire au système : V8 garde les pages
  dans sa réserve et les donne à l'isolate suivant. C'est ce que la branche
  `feat/sandbox-memory-headroom` a aussi constaté. La mémoire reste quand
  même **bornée** par ce qu'utilisent les exécutions en cours, au lieu de
  s'accumuler.
- La colonne CPU ci-dessus vient des matrices 1 et 3, prises **sous forte
  charge** (PSI 8–27 %). Série refaite ensuite (matrice 4 : 5 tours
  alternés ; PSI 1 % au début et à la fin, mais 1–41 % pendant, médiane
  ~11 %, à cause d'autres agents) :

  | Stratégie | CPU processus / exéc. | RSS max | RSS au repos |
  | --- | --- | --- | --- |
  | reused | 14,7 ms | 1 995 Mo | 1 944 Mo |
  | recycle-n:10 | 13,6 ms | 448 Mo | 423 Mo |
  | recycle-mib:32 | 13,6 ms | 502 Mo | 436 Mo |
  | snap-boot+prewarm `--always-sparkplug` | 16,6 ms | 335 Mo | 277 Mo |
  | fresh | 16,0 ms | 333 Mo | 280 Mo |

  Mêmes conclusions : le recyclage ne coûte rien (il semble même un peu
  moins cher, −7 % : un tas plus petit coûte moins à ramasser ; à confirmer,
  c'est proche du bruit). L'isolate neuf coûte +9 à +13 % sur ce mélange.

## Ce qui casse ou change

Inventaire de ce qui dépend de l'isolate dans `crates/funrun-sandbox` :

| Élément | Isolate gardé | Isolate neuf |
| --- | --- | --- |
| `Engine::scripts` (64 bundles compilés), bootstrap compilé | gardés | perdus : recompilés à chaque fois (code cache) ou dans le snapshot |
| code cache du `Load` (`Bundle::cache`) | accepté | **rejeté** dans un isolate issu d'un snapshot (voir plus haut) |
| bytecode, code Sparkplug, caches internes de V8 | gardés | perdus (compensé par `--always-sparkplug`) |
| `HeapGuard` (`hit`, `live_peak`), limite de tas, rappel `near_heap_limit` | par isolate, remis à zéro à chaque fois | identique, mais neuf : le `peak_heap_bytes` devient exact (plus de déchets des exécutions précédentes à soustraire) |
| `BufferBudget` (ArrayBuffers + colonnes d'historique) | **les buffers d'exécutions précédentes pas encore ramassés comptent dans le budget** : les colonnes (`charged_backing_store`) échouent sans GC préalable, donc un `memory_limit` est possible à cause de l'exécution d'avant (lu dans le code, non mesuré) | toujours à zéro au départ |
| `set_allow_atomics_wait(false)`, refus de WebAssembly, politique des microtâches | posés à la création | à reposer à chaque création (déjà dans `Engine::new`) |
| `Private::for_api` (champs privés des erreurs SDK) | registre de l'isolate | recréé (il est aussi dans le snapshot) |
| slot `ExecSlot`, `ReadClock`, `Running` (watchdog) | déjà par exécution | inchangé |
| lecteur d'historique (`ColumnsReader`, index live, cache de pages) | par processus | **inchangé** |
| `WeakRef` | marche dans une exécution | idem (rien ne survit déjà d'un contexte à l'autre) |
| `FinalizationRegistry`, `SharedArrayBuffer`, WebAssembly | retirés | retirés |
| `Atomics` | présent, inutile sans SAB, `wait` refusé | idem |
| `Math.random` | graine par isolate | **regraine à chaque isolate** (vérifié : valeurs différentes) |
| graine de hachage des chaînes | par isolate | à vérifier avant la prod que le snapshot est « rehashable » (`StartupData::can_be_rehashed`, non vérifié ici) |
| `cpu_ms` facturé | — | inclut la création (~1 ms) sauf avec `+prewarm` ; la destruction se fait après `Done` |
| sécurité | un tas corrompu par un bug JIT reste dans l'isolate pour les exécutions suivantes du même compte | rien ne survit à l'exécution : plus propre |

Propres à `snap-full` (bundle dans le snapshot) :

- **Plantage du processus** : `Error.stackTraceLimit = 3` au premier niveau
  du bundle donne, à chaque exécution, `Check failed: LinearSearch(...) ==
  NotFound()` dans `Genesis::InstallSpecialObjects`, puis un abort de tout le
  sandbox du compte. Reproduit avec un bundle d'une ligne, avec `effect` (qui
  touche à `Error.stackTraceLimit`), avec et sans les options V8. Prototypes
  modifiés (`Array.prototype.sum`, propriété ajoutée à `Object.prototype`) :
  OK. V8 ne promet pas de savoir sérialiser n'importe quel tas modifié par du
  code tiers : il faudrait valider chaque snapshot dans un processus jetable
  au déploiement, avec un repli.
- **Code de premier niveau figé au déploiement** : mesuré, `Math.random()`
  et `Date.now()` du premier niveau donnent la même valeur à chaque
  exécution, celle du `Load`. Aujourd'hui, ils sont réévalués à chaque
  exécution. Un `console.log` du premier niveau ne sortirait plus à chaque
  exécution.

`snap-boot` garde exactement la sémantique d'aujourd'hui : le bundle est
évalué dans chaque contexte. Seul l'état du bootstrap, qui est à nous, est
dans le snapshot.

## Ce que les clients remarqueraient

- **Recyclage (recommandé)** : rien, sauf le rare cas où leur exécution tombe
  juste après un recyclage. Elle paie alors le démarrage « froid », comme
  aujourd'hui juste après le démarrage du sandbox : +40 ms sur un job moyen,
  +2,5 ms sur une petite exécution, une fois toutes les N exécutions du
  slot. Moins d'arrêts du sandbox entier pour dépassement de mémoire, donc
  moins d'échecs `Infrastructure`.
- **Isolate neuf par exécution (`snap-boot` + options)** : `cpu_ms` un peu
  plus haut (+0,8 à +1,2 ms par petite exécution, +9 % sur un job moyen, +18 %
  au démarrage pour un bundle de 872 Ko). Le reste est identique.
- **`snap-full`** : des plantages, et des valeurs figées au premier niveau du
  code. À ne pas faire.

## Recommandation

**Hybride, en deux temps.**

1. Maintenant : **recycler l'isolate** du slot après `Done`, quand
   `used_heap_size + ArrayBuffers > 32 Mio`, ou toutes les 20 exécutions
   (filet de sécurité). Sur le test à 8 slots, ça coupe la mémoire par ~4
   (1,95 Go → ~0,5 Go), sans coût CPU mesurable. Ça s'ajoute à la branche
   headroom : celle-ci lance un GC complet quand la mémoire du processus
   approche du plafond (~94 ms pour 250 Mio d'après son commit, chiffre
   non mesuré ici). Le recyclage, lui, empêche l'accumulation dès le
   départ, pour ~2–5 ms de destruction hors facturation.
2. Plus tard, seulement si on veut l'hygiène « rien ne survit » (sécurité)
   ou ~0,3 Go stable : **isolate neuf par exécution avec `snap-boot`**,
   `--always-sparkplug`, un code cache fait dans un isolate du snapshot, et
   la création pré-chauffée après `Done`. Coût : ~+1 ms par petite exécution,
   +9 % sur les jobs moyens.

Seuils : 32 Mio donne 0,5 Go ; 64 Mio donne 0,73 Go ; 128 Mio donne
1,26 Go ; 256 Mio ne sert à rien. Par nombre d'exécutions : 10 donne
0,45 Go ; 50 donne 1,08 Go ; 200 ne sert à rien.

`--always-sparkplug` seul, sur l'isolate gardé, est **déconseillé** :
1re exécution plus rapide (106 → 86 ms), mais régime établi plus lent
(+9 % sur `scan` : 66,8 contre 61,1 ms, matrice 1) et +0,1 ms par petite
exécution.

## Coût d'implémentation (estimé)

| Option | Travail | Risque |
| --- | --- | --- |
| Recyclage par seuil | ~50 lignes dans `worker.rs` (compteur d'exécutions, mesure après `Done`, destruction), un réglage, un test ; ½ jour | faible |
| `snap-boot` en prod | snapshot du bootstrap (au démarrage du sandbox, avant seccomp, ~12 ms), références externes des natives, code cache par snapshot au `Load`, création pré-chauffée, `--always-sparkplug`, tests de sémantique : ~2–3 jours | moyen : le snapshot dépend exactement du binaire V8 (à refaire à chaque démarrage, jamais stocké) ; à revérifier à chaque mise à jour de rusty_v8 |
| `snap-full` | validation de chaque snapshot dans un processus jetable, repli sur `snap-boot`, une version par programme, sémantique du premier niveau à documenter : ~1 semaine | **élevé** (abort de V8 sur du code client courant) |

## Reproduire

```sh
(cd funrun/sdk && npm ci && npm run build)
node crates/funrun-sandbox/bench/build-fresh.mjs /tmp/fi-bundles
cargo build --release -p funrun-sandbox --features research-isolates --example fresh_isolates_bench
B=target/release/examples/fresh_isolates_bench
$B /tmp/fi-bundles 5 "reused,snap-boot,snap-full,recycle-mib:32" "start:fresh.js,tiny,tinyread,medium,driver,rss8" > out.txt
python3 -I crates/funrun-sandbox/bench/fresh-summary.py out.txt
# traces JIT et GC d'une charge :
FUNRUN_RESEARCH_ISOLATES=reused FUNRUN_RESEARCH_V8_FLAGS="--trace-opt --trace-deopt" $B --child medium /tmp/fi-bundles
cargo test -p funrun-sandbox --features research-isolates --lib --test research_isolates
```
