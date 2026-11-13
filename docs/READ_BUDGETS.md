# Budgets de lecture d'historique : mesures et mode `meter`

Ce que coûtent au serveur les lectures d'historique d'une exécution
(`ctx.data.*`) quand on ne les limite pas, et les réglages qui en découlent.
Mesuré le 2026-11-12. Rien n'est allumé par défaut :
`FUNRUN_READ_LIMIT_MODE=strict` garde les limites d'avant.

## Ce qui a changé pour la durée (60 s)

Le temps passé à **attendre** l'historique (décompression, disque, file de
lecture du compte) ne compte plus dans les 60 s de durée d'une exécution :

- le sandbox mesure le temps réel passé dans chaque appel au lecteur
  (`ReadClock::wall_ns`, `crates/funrun-sandbox/src/watchdog.rs`) : lectures
  d'heures, `tokenTotals`, `tokenInfo`, `volumeSearch`, indications de lot ;
- un thread du sandbox envoie ce total à l'orchestrateur
  (`FromSandbox::ReadWait`) par pas de 200 ms au moins ; le sandbox ne
  repousse sa propre limite que **après** l'envoi ; l'orchestrateur repousse
  la sienne (limite + délai de grâce) du plus grand total reçu. Si l'envoi
  bloque (socket pleine), la limite du sandbox cesse d'être repoussée : sûr ;
- un total envoyé peut arriver en retard : toutes les exécutions d'un
  processus partagent une socket lue dans l'ordre, et quand le canal d'une
  exécution est plein (beaucoup d'appels `ctx` non attendus, servis
  lentement), l'orchestrateur cesse de lire la socket ; les `ReadWait` des
  autres attendent derrière. L'orchestrateur ajoute donc à chaque exécution
  le temps pendant lequel la lecture de la socket a été bloquée par **une
  autre** exécution depuis son début (`sandbox::ReadWait`, `Stalls`) ;
  celle qui bloque n'en reçoit rien. Ainsi il ne tue pas une exécution que
  le sandbox laisse encore tourner. Ce temps ne fait que reculer le filet
  de sécurité de l'orchestrateur : la vraie limite reste celle du sandbox ;
- un `ReadWait` porte le numéro de tentative : un total en retard d'une
  tentative ne s'applique pas à la suivante ;
- une seule lecture rend au plus `read_call_wait_ms` (2 min,
  `FUNRUN_EXEC_READ_CALL_WAIT_MS`) : une lecture bloquée finit par compter
  et l'exécution s'arrête à la limite de durée, sans attendre 15 min ;
- garde-fou : au plus `read_wait_ms` (14 min, `FUNRUN_EXEC_READ_WAIT_MS`)
  est rendu, donc une exécution dure **15 min au plus** (plus la seconde de
  GC forcés déjà rendue avant, sous le délai de grâce). Le plafond est
  appliqué des deux côtés : l'orchestrateur ne croit pas un sandbox qui
  enverrait davantage. À ce plafond, l'arrêt est `wall_limit` (posé par le
  sandbox) ou `execution_timeout` (posé par l'orchestrateur quand le délai
  de grâce passe aussi), tous deux de type `limit` ;
- `ctx.jobs.wait` rend la main au plus tard à la limite connue **au moment
  de l'appel** : des lectures faites pendant qu'il attend (par une autre
  promesse) ne l'allongent pas ; les travaux pas encore finis sont alors
  renvoyés `queued` ou `running`, comme avec `timeoutMs` ;
- comptent toujours : le code, `ctx.jobs.wait`, les autres appels `ctx` et
  `ctx.storage`. Le stockage est servi par l'orchestrateur avec son propre
  budget (1 Gio lu + écrit par exécution) et son propre rythme par compte :
  ce n'est pas l'historique, et l'exclure laisserait une exécution tenir sa
  place en attendant des opérations volontairement ralenties ;
- les déploiements (vérification, migration) ne rendent rien
  (`read_wait_ms: 0`) : ils restent sous le délai du proxy de la passerelle ;
- mesures inchangées : `wallMs` reste la durée réelle, lectures comprises ;
  `readMs` le CPU des lectures.

## Partage des processus et longues exécutions

Avant, un processus de compte occupé sans pause depuis `FUNRUN_SANDBOX_HOLD_MS`
(2 min) était tué pour un autre compte qui attendait une place
(`sandbox_preempted`) et ses exécutions relancées de zéro. Avec des
exécutions qui durent jusqu'à 15 min, une exécution longue aurait pu être
relancée plusieurs fois sans jamais finir. Règle choisie (`Pool::can_host`,
`drain_hog`, `crates/funrun/src/sandbox.rs`) :

- le processus n'est plus tué : il est **vidé**. Il ne démarre plus de
  nouvelle exécution de son compte ; celles en cours finissent normalement,
  dans leurs limites (rien n'est arrêté ni relancé) ; dès qu'il est vide, la
  place va au compte qui attend (un processus vidé passe avant les autres
  processus inactifs) ;
- les jobs qu'une exécution en cours de ce processus attend dans
  `ctx.jobs.wait` (ses enfants, et leurs `continue`, du même workflow
  qu'elle : `WaitSlot::track`) démarrent quand même sur ce processus vidé :
  sinon le parent garde la place jusqu'à sa limite en attendant un enfant
  qui ne peut pas partir, et le compte qui attend n'y gagne rien. Les autres
  jobs du compte (autres workflows, `onComplete`) attendent ;
- cette exception est bornée dans le temps (`Drain::before`) : elle ne vaut
  que tant qu'une des exécutions **déjà en cours au début du vidage** tourne
  encore dans sa limite (durée, repoussée par les attentes de lecture
  accordées, au plus `read_wait_ms`). Donc au plus une limite d'exécution
  après le début du vidage ; ensuite plus rien ne démarre, et ce qui a
  démarré entre-temps finit dans sa propre limite. Sans cette borne, des
  exécutions qui s'attendent l'une l'autre (A attend B un court instant puis
  fait `continue`, B attend A et suit ses `continue`, etc.) feraient
  démarrer chacune la suivante et le processus ne se viderait jamais (seule
  limite : les 256 tentatives du workflow, soit des heures) ;
- on vide le processus dont les exécutions en cours finissent le plus tôt
  (limite de durée, repoussée par les attentes de lecture), à égalité celui
  occupé depuis le plus longtemps : la place se libère plus vite ;
- un seul processus est vidé à la fois, pour un compte précis : plusieurs
  comptes qui attendent sont servis un vidage après l'autre. Le vidage est
  annulé dès que ce compte a eu une place ailleurs, ou n'a plus rien de
  lançable en file (compte autorisé) depuis 1 s **et** depuis deux rondes du
  planificateur (une ronde passe au moins toutes les 250 ms ; compter les
  rondes évite d'annuler sur une ronde lente sous charge, ou sur une
  vérification hors ronde) : le processus sert de nouveau son compte, et un
  autre compte qui attend peut faire vider un processus aussitôt. Une fois
  vide, le processus est gardé pour le compte pour lequel il a été vidé (un
  troisième compte ne le prend pas). Un processus vidé que personne ne prend
  dans les 2 s qui suivent sa dernière exécution sert de nouveau à tous ;
- coût pour le compte qui attend : il attend la fin des exécutions en cours,
  au plus leur limite (60 s sans lectures, 15 min avec), plus celle des jobs
  attendus démarrés pendant ce temps (donc au plus deux limites), au lieu
  d'avoir la place tout de suite. C'est le choix le moins surprenant pour les deux
  côtés : aucune exécution ne recommence, et le compte qui occupe la place
  ne peut pas la garder en enchaînant de nouvelles exécutions.

Places de replay (3 replays à la fois en tout, 2 exécutions de replay par
compte) : rien ne change. Un replay garde sa durée maximale de 30 min en
tout, attentes de lecture comprises (`FUNRUN_REPLAY_MAX_DURATION_MS`) : des
lectures longues ne lui font pas garder une place plus longtemps ; elles
réduisent seulement ce qu'il fait dans ces 30 min.

## Où le travail se fait

- **CPU** : la décompression (zstd) et le décodage des blocs se font dans le
  processus sandbox du compte, **sur le thread de l'exécution**, pendant
  l'appel (`sealed.rs`, `decompress_frame` ; appel enveloppé par
  `ReadClock::measure` dans `natives.rs`). C'est ce temps que compte
  `readMs`. Les threads de la file de lecture du même processus ne font que
  les `pread` et les indications au noyau (moins de 1 % du CPU mesuré
  ci-dessous).
- **Mémoire** : une heure à la fois. Les colonnes rendues vont dans des
  tampons comptés dans le tas de 256 Mio de l'exécution : une lecture sans
  limite de volume ne fait pas grossir la mémoire si le code ne garde pas
  les heures. Le lecteur lui-même reste sous 80 Mio (processus entier).
- **Disque** : les blocs compressés (~0,38 octet lu sur le disque par octet
  compté dans `readBytes`).

## Mesures

Store `/home/johann/coldbench/store` (copie en lecture seule, 24 heures
réelles du 2026-11-06 16 h au 2026-11-07 16 h, 77 039 tokens, 22 millions de
trades). Programme : `crates/history-columns/examples/read_budget_cost.rs`
(séries : `research/read-budgets/series.sh`, résultats bruts à côté ; une exécution = un thread qui lit heure par heure, comme une boucle
`for await`). Machine de dev (Ryzen 5 3600, NVMe), épinglé sur 4 cœurs
(`taskset -c 6-9`), médiane de 5 passes, CPU = temps CPU du thread.
Pression CPU (`/proc/pressure/cpu` avg10) ≤ 0,5 % pendant toutes les passes.
« Froid » : pages du store chassées du cache avant la passe
(`POSIX_FADV_DONTNEED`).

Attention : pendant les passes, un autre banc (`derived_bench check`, un
thread sur le cœur 2) lisait le même store. La pression CPU est restée
basse, mais mes passes froides chassaient aussi ses pages, et ses lectures
ont pu toucher mes passes froides (pression E/S avg10 jusqu'à 5 %).

| Lecture (1 jour)                  | CPU     | Durée   | Compté `readBytes` | Lu sur disque (froid) | Mémoire max (processus) |
| --------------------------------- | ------- | ------- | ------------------ | --------------------- | ----------------------- |
| token le plus actif, chaud        | 0,26 s  | 0,27 s  | 40,8 Mio           | 0                     | 35 Mio                  |
| token le plus actif, froid        | 0,27 s  | 0,29 s  | 40,8 Mio           | 14,4 Mio              | 36 Mio                  |
| le même, colonnes `market`, froid | 0,39 s  | 0,41 s  | 61,4 Mio           | 14,3 Mio              | 42 Mio                  |
| tous les tokens, chaud            | 91,6 s  | 91,9 s  | 3 255 Mio          | 0                     | 78 Mio                  |
| tous les tokens, froid            | 99,6 s  | 104,2 s | 3 255 Mio          | 1 251 Mio             | 77 Mio                  |

Le token le plus actif fait 288 124 trades sur la journée. Tous les tokens :
237 716 appels de lecture (médiane 0,4 ms, 99e centile 2,3 ms chaud et 3 ms
froid). Le disque n'est pas le goulot ici : froid coûte ~9 % de CPU et
~13 % de durée de plus. Le coût de « tous les tokens » vient surtout du
nombre de tokens (77 000 lectures de fenêtre, ~1,2 ms chacune).

### Extrapolation (estimée, pas mesurée)

Le store n'a qu'un jour : 7 et 30 jours sont ce jour multiplié par 7 et 30.
Pour le token le plus actif c'est un plafond (un token aussi actif tout un
mois est rare).

| Lecture                       | CPU      | Compté `readBytes` | Disque (froid) |
| ----------------------------- | -------- | ------------------ | -------------- |
| token le plus actif, 7 jours  | ~1,9 s   | ~286 Mio           | ~100 Mio       |
| le même avec `market`         | ~2,7 s   | ~430 Mio           | ~100 Mio       |
| token le plus actif, 30 jours | ~8 s     | ~1,2 Gio           | ~430 Mio       |
| le même avec `market`         | ~12 s    | ~1,8 Gio           | ~430 Mio       |
| tous les tokens, 7 jours      | ~11 min  | ~22 Gio            | ~8,6 Gio       |
| tous les tokens, 30 jours     | ~50 min  | ~95 Gio            | ~37 Gio        |

Lecture de ces chiffres :

- en `strict`, ce qui bloque un backtest de 30 jours sur un token actif est
  le **volume** (256 Mio, atteint vers 6 jours du token le plus actif, 4 avec
  `market`), pas le temps de lecture (30 s de CPU ≈ 110 jours du même token) ;
- tous les tokens sur 30 jours ne tient pas dans une exécution : à ~100 s
  de CPU de lecture par jour, le plafond `meter` de 300 s de temps de
  lecture couvre ~3 jours (les 30 s de `strict`, ~7 h). Les 15 min de durée
  maximale ne sont pas ce qui limite (elles couvriraient ~9 jours).

## Mode `meter` (préparé, coupé par défaut)

`FUNRUN_READ_LIMIT_MODE=meter` remplace les limites strictes de lecture par
des plafonds de sécurité (`Options::set_read_limits`,
`crates/funrun/src/model.rs`). Il ne baisse jamais une limite : un appel qui
passe en `strict` passe en `meter`. Les mesures d'usage ne changent pas.

| Plafond (`meter`)         | Défaut  | Variable                         | Pourquoi |
| ------------------------- | ------- | -------------------------------- | -------- |
| volume par exécution      | 16 Gio  | `FUNRUN_METER_EXEC_READ_MB`      | 30 jours du token le plus actif avec `market` (~1,8 Gio) ~9 fois |
| temps de lecture par exécution | 300 s | `FUNRUN_METER_EXEC_READ_MS`   | ~25 fois ces 30 jours ; ~3 jours de tous les tokens ; une boucle de lecture folle coûte au plus 5 min d'un cœur |
| volume par workflow       | 64 Gio  | `FUNRUN_METER_WORKFLOW_READ_MB`  | 4 exécutions pleines |
| temps de lecture par workflow | 1 800 s | `FUNRUN_METER_WORKFLOW_READ_MS` | 6 exécutions pleines (un parent et ses enfants) |

Repère : les replays ont déjà des budgets de cet ordre
(`FUNRUN_REPLAY_READ_MB` 8 192, `FUNRUN_REPLAY_CPU_MS` 600 000).

## Équité entre comptes

La file de lecture équitable est **par processus**, donc entre les
exécutions d'un même compte (docs/READ_PATH.md). Entre comptes, rien
d'autre que le noyau : le disque (file NVMe) et le CPU, partagé **thread par
thread** (les cgroups des sandboxes ne règlent que la mémoire, pas de
`cpu.weight`). En production le conteneur funrun a **4 CPU** en tout
(`FUNRUN_CPUS`) et 4 processus de compte au plus.

Mesure (2026-11-13, `research/read-budgets/contention.sh`, résultats bruts à côté) : un « petit » compte lit à
froid, seul puis pendant que 1 ou 8 gros lecteurs (processus à part, chacun
lisant à froid des milliers de tokens en boucle) tournent sur les cœurs
2-5. Le petit compte lit sur les mêmes cœurs (CPU et disque partagés) ou sur
les cœurs 0-1 (disque et mémoire partagés seulement). 5 passes par cas,
médianes de la durée totale de la lecture.

| Petit compte lit (1 jour, froid)  | seul   | + 1 gros lecteur | + 8 gros lecteurs |
| --------------------------------- | ------ | ---------------- | ----------------- |
| token le plus actif, mêmes cœurs  | 662 ms | 729 ms (+10 %)   | 990 ms (+50 %), pire 2,0 s |
| token le plus actif, autres cœurs | 297 ms | 304 ms (+2 %)    | 405 ms (+36 %)    |
| petit token, mêmes cœurs          | 22 ms  | 25 ms            | 65 ms (×3)        |
| petit token, autres cœurs         | 10 ms  | 15 ms            | 51 ms (×5)        |

Charge : un autre agent travaillait sur les cœurs 6-11 (frères SMT de 0-5) :
la ligne « mêmes cœurs, seul » est déjà ralentie par lui (366 ms de CPU
contre 275 ms sur 0-1), ne comparer qu'à l'intérieur d'une ligne. Pression
CPU avg10 ≤ 4 % seul, ≤ 13 % avec un gros lecteur, **39 %** avec huit (c'est
la charge mesurée : 8 lecteurs sur 4 cœurs) ; pression E/S jusqu'à 18 %.

Ce que ça dit :

- un autre compte qui lit énormément ne gêne presque pas (+2 à +10 %) ;
- huit gros lecteurs en même temps (les 8 places d'un compte) rendent les
  lectures d'un petit compte 1,4 à 5 fois plus lentes, surtout par l'attente
  du disque à froid ; elles restent sous la seconde pour un jour ;
- cette situation est **déjà possible aujourd'hui** en `strict` : un compte
  peut enchaîner des exécutions de 30 s de lecture sur ses 8 places, sans
  limite par jour. `meter` permet des exécutions plus longues (15 min au
  plus), pas plus de lecteurs à la fois.

## Faut-il un budget de décompression par compte et par jour ?

Pas pour la sécurité : ni la mémoire (une heure à la fois, tas de 256 Mio)
ni le disque (lectures sous la seconde même avec 8 gros lecteurs) ne
débordent. Le vrai partage est le **CPU** : sur 4 CPU, 8 threads d'un compte
qui décompressent face à 1 thread d'un autre compte laissent à ce dernier
environ 1/9 du CPU. C'est vrai en `strict` comme en `meter`.

Propositions, dans l'ordre :

1. **Poids CPU égal par compte** : `cpu.weight` sur le cgroup de chaque
   sandbox (les cgroups mémoire existent déjà, `crates/funrun/src/isolation.rs`).
   Sous contention, chaque compte a alors sa part du CPU quel que soit son
   nombre de threads ; sans contention, rien ne change. C'est ce qui protège
   les autres comptes, dans les deux modes. Non fait ici.
2. Un budget par jour seulement comme limite commerciale ou anti-abus, et
   d'abord mesuré sans bloquer : par exemple **2 h de temps de lecture (CPU)
   par compte et par jour**. C'est ~600 backtests de 30 jours du token le
   plus actif avec `market` (~12 s chacun), ~70 jours de tous les tokens, ou
   8 places pleines pendant 15 min. Les mesures par jour existent déjà
   (`readMs` de `GET /v1/functions/measurements`).

## Ce qui n'est pas vérifié

- Un seul jour de données : 7 et 30 jours sont extrapolés (linéaire).
- Machine de dev (NVMe local, Ryzen 5 3600), pas la machine de production.
- Le store de banc est en index v1 ; la production passe en v2, où l'index
  coûte moins sur les tokens actifs : les lectures à froid y sont plutôt
  moins chères.
- Les gros lecteurs du test d'équité sont des processus séparés (un par
  lecteur), pas 8 exécutions d'un même sandbox (qui partageraient une file de
  lecture).
- `cpu.weight` par compte : proposé, pas mesuré.
