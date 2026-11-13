# Guide de mise en production : funrun v2 + stockage THP2 v2

Ce guide met en production la PR d'intégration #42 « funrun v2 + THP2 storage
v2 » (PR #34, #35, #38, #36, #37, #39, #40 et #41 réunies, plus les
corrections faites sur la branche `release/funrun-v2-storage`). Il est écrit pour être
suivi pas à pas, dans l'ordre.

- **[toi]** : une étape que tu fais toi-même (Coolify, Convex, GitHub, ou une
  commande sur le serveur).
- **[agent, avec ton accord]** : une étape qu'un agent peut faire pour toi, mais
  seulement quand tu le lui demandes. Aujourd'hui, l'utilisateur `zyrk` du
  serveur **n'a pas le droit d'utiliser Docker** (vérifié le 10 novembre) :
  l'agent peut seulement lire (place disque, mémoire, fichiers). Pour les
  commandes `docker run …`, soit tu les lances toi-même, soit tu donnes ce
  droit à l'agent pour la durée de la mise en production.

Rétention prévue : **30 jours**. Le passage à 60 jours est décrit à part, à la
fin, et n'est pas nécessaire maintenant.

**Calendrier en bref** :

| Moment | Quoi | Durée |
| --- | --- | --- |
| Avant (A0 à A9) | réglages, variables, composes, message aux clients | ≈ 1 h |
| A10 | sauvegardes et test du retour arrière, **juste avant le merge**, en période creuse | 20 à 30 min (direct coupé 5 à 15 min) |
| P1 | merge, CI, déploiement | 15 à 30 min (jusqu'à 40 min la première fois : les caches de `main` repartent à vide) |
| Observation | Ap1 fait, rien d'anormal ; retour arrière encore possible | **≈ 24 h** |
| P2 | `upgrade-hours` — **début = point de non-retour** | **≈ 9 h 30** (2 workers), ≈ 5 h (4 workers) |
| P3 | `drop-wallet-tables` | ≈ 40 s (1 à 2 min au plus, direct coupé autant) |
| P4 | contrôle de finalité (`thp2-order`, seul) | **minutes** pour les 3 derniers jours, ≈ 10 à 12 h pour les 30 jours, en fond, dès P1 |
| P4 | noms des tokens (`names-from-archives`) | 1 à 2 jours, en fond |
| Après (Ap1 à Ap6) | vérifications, nettoyage | ≈ 1 h |

En tout : ≈ 1 h 30 de préparation le jour J, 24 h d'observation, puis
≈ 9 h 30 de P2 (sans surveillance continue) et quelques minutes pour P3.

L'ordre complet de la chaîne (SQD, 2 à 3 jours et ≈ 360 Go) **n'est
plus sur le chemin** : il est décrit à part, en annexe, et reste optionnel.

## Raccourcis utilisés dans ce guide

Sur le serveur Contabo (`ssh -i ~/.ssh/contabo-vps zyrk@5.189.173.137`), avec
un compte qui a le droit d'utiliser Docker :

```sh
V=6u5xevgcihosduqswjogl2jl_thp2-data          # volume THP2 (vérifier : docker volume ls | grep thp2-data)
IMG=ghcr.io/johannc-dev/token-history-rust:<sha du merge>   # nouvelle image Rust
run() { docker run --rm -v "$V":/data --user 10001 "$IMG" history2 "$@"; }
sh_() { docker run --rm -v "$V":/data --user 10001 alpine:3.22 sh -ec "$1"; }
# En root, seulement pour installer sqlite (apk exige root) ; rendre ensuite
# les fichiers créés à l'utilisateur 10001 (chown), comme le reste du volume.
sh_root() { docker run --rm -v "$V":/data alpine:3.22 sh -ec "$1"; }
F=<uuid funrun>_funrun-data                   # volume funrun (docker volume ls | grep funrun-data)
shf() { docker run --rm -v "$F":/data/funrun alpine:3.22 sh -ec "$1"; }
```

`<sha du merge>` : les 40 caractères du commit de merge sur `main` (visible sur
GitHub). Tant que l'image neuve n'existe pas (avant le merge), `sh_` suffit.
`sh -e` et `&&` : la commande s'arrête à la première erreur au lieu de
continuer.

---

# Avant

### A0. Réglages GitHub et runner — [toi] (recommandé, pas bloquant)

Le runner `nathan-linux` lance les tests des PR **et** construit et déploie la
production. La CI refuse déjà le code venant d'un fork et sépare les caches
(`docs/DEPLOY.md`, « Sécurité de la CI »). À faire dans GitHub
(*Settings*), sans urgence pour cette mise en production :

- *Actions → General → Fork pull request workflows* : laisser **décoché**
  « Run workflows from fork pull requests » (dépôt privé : c'est le défaut).
- *Settings → General* : décocher *Allow forking* si personne n'en a besoin.
- *Environments → production* : *Deployment branches* = `main` seulement ;
  y déplacer le secret `COOLIFY_TOKEN` (il est aujourd'hui au niveau du
  dépôt, donc lisible par un job de PR qui le demanderait).
- *Branches* : protéger `main` (PR obligatoire, checks verts).
- *Actions → General → Actions permissions* : « Require actions to be pinned
  to a full-length commit SHA » (la CI est déjà épinglée).

### A1. Fusionner seulement quand la CI est verte — [toi]

- **Où** : GitHub → *Pull requests* → « funrun v2 + THP2 storage v2:
  integration ».
- **Quoi** : vérifier que toutes les vérifications sont vertes (`changes`,
  `rust`, `funrun`, `gateway`, `sdk`, `dashboard`). Ne pas fusionner les PR
  #34 à #41 une par une : elles sont toutes dans celle-ci, et les fermer après.
- **Attention** : le merge **déclenche le déploiement** (la CI construit les
  images puis déploie funrun, puis rust, puis la gateway, puis le dashboard).
  Toutes les étapes A2 à A10 doivent donc être faites **avant** de cliquer
  *Merge*.
- **Durée** : 1 min (plus l'attente de la CI, 5 à 20 min). Le job `rust`
  s'arrête de lui-même après 30 min (`timeout-minutes: 30`, normalement 2 à
  4 min, ≈ 15 à froid) : un test bloqué fait échouer le job au lieu d'occuper
  le runner. *Re-run failed jobs* suffit si c'était un hasard.
- **Si ça échoue** : ne pas fusionner ; demander à un agent de corriger la CI.

### A2. Bloquer la rétention à 30 jours — [agent, avec ton accord] (droit Docker requis)

C'est **le plus important** : si le fichier `live/retention_days` contient une
autre valeur, la nouvelle version l'applique dès son démarrage. Une valeur
plus petite **supprime pour de bon** les jours plus anciens ; une valeur plus
grande lance un gros rattrapage qui gêne l'étape P2.

D'abord **lire** la valeur actuelle, et n'écrire 30 que si le fichier est
absent ou vaut déjà 30 :

```sh
sh_ 'f=/data/thp2/live/retention_days
v=$(tr -d " \n" 2>/dev/null < "$f" || true)
echo "actuel: ${v:-absent}"
if [ -z "$v" ] || [ "$v" = 30 ]; then echo 30 > "$f" && echo "écrit: $(cat "$f")"
else echo "STOP: retention_days vaut $v, rien écrit"; exit 1; fi'
```

- **Résultat attendu** : `actuel: absent` ou `actuel: 30`, puis `écrit: 30`.
- **Si la commande affiche `STOP`** : **s'arrêter et décider** avant toute
  suite. Une autre valeur veut dire que quelqu'un l'a changée exprès : la
  remplacer par 30 supprimerait pour de bon les jours au-delà de 30 (si elle
  est plus grande) ou lancerait un rattrapage (si elle est plus petite, au
  prochain passage à 30). Ne pas fusionner tant que ce n'est pas tranché.
- **Durée** : quelques secondes.
- **Si ça échoue** : ne pas fusionner. Un « permission denied » veut dire que
  le compte n'a pas le droit Docker.

### A3. Préparer le retour arrière — [toi]

Les sauvegardes elles-mêmes se font **le plus tard possible, juste avant le
merge** (A10) : tout ce qui est écrit entre une sauvegarde et le merge serait
perdu en cas de retour arrière. Ici, seulement noter ce qu'il faudra
remettre :

- Coolify, ressource **rust** : valeur actuelle de `RUST_SHA`, et une copie
  du compose actuel (sans `thp2-order`) dans un fichier à part.
- Coolify, ressource **funrun** : valeur actuelle de `FUNRUN_SHA`, et une
  copie de son compose actuel.
- Coolify, **gateway** et **dashboard** : le tag d'image actuel.
- `F` : le nom exact du volume funrun (`docker volume ls | grep funrun-data`).

**Le volume qui portera le stockage `durable`.** Le stockage des comptes
(`ctx.storage`, dont l'espace `durable` qui n'expire jamais) sera dans le
**même volume** `funrun-data`, dossier `/data/funrun/storage`. Il est vide
aujourd'hui : rien à copier maintenant. Mais à partir de la mise en
production, **ce volume contient des données de clients à garder** : l'ajouter
aux sauvegardes régulières du serveur (au minimum : `funrun.sqlite` avec
`.backup`, et le dossier `storage/` copié funrun arrêté).

- **Durée** : 5 min.

### A4. Place disque et réseau — [agent, avec ton accord] (lecture seule)

```sh
df -h /
```

Le 10 novembre : 363 Go libres sur 436 Go. Il faut au moins :

| Pour quoi | Place |
| --- | --- |
| Sauvegarde de l'index (A10) | ≈ 17 Go, rendus après P3 (Ap3) |
| Mise à niveau de l'index au démarrage | ≈ 4 Go temporaires |
| `upgrade-hours` (P2) | **≥ 28 Go libres** (+24 Go qui restent) |
| `drop-wallet-tables` (P3) | ≥ 5 Go temporaires |
| Stockage des comptes (plafond par défaut) | jusqu'à 50 Go (`FUNRUN_STORAGE_DISK_CAP_GB`, dont 5 Go gardés pour `durable`) |
| THP2 à 30 jours, une fois tout fini | ≈ 55 Go |

**Budget disque : 200 Go au total** pour THP2, les sauvegardes et le
stockage des comptes (le disque est plus grand, mais il porte aussi le reste
du serveur). Le calcul, au pire moment de chaque phase :

| | Migration (P2 → P3, 30 j) | Après Ap3 (30 j) | 60 jours (Ap4) |
| --- | --- | --- | --- |
| THP2, régime établi | 55 Go | 55 Go | 110 Go |
| Anciennes tables wallet (jusqu'à P3) | 13 Go | — | — |
| Copie temporaire de P3 | 5 Go | — | — |
| Sauvegarde de l'index v0 (jusqu'à Ap3) | 17 Go | — | — |
| Sauvegarde funrun, archive en cours de `names-from-archives` | ≈ 1 Go | ≈ 1 Go | ≈ 1 Go |
| **THP2 + sauvegardes** | **≈ 90 Go** | **≈ 56 Go** | **≈ 111 Go** |
| Stockage des comptes (plafond `FUNRUN_STORAGE_DISK_CAP_GB`, défaut 50) | 50 Go | 50 Go | 50 Go (85 Go au plus) |
| **Total** | **≈ 140 Go** | **≈ 106 Go** | **≈ 161 Go** (≤ 200 Go) |

Donc : avec le plafond par défaut (50 Go), tout tient dans les 200 Go, même
pendant la migration et même à 60 jours. **Ne jamais monter le plafond
au-delà de 85 Go** si la rétention passe à 60 jours (Ap4), ni au-delà de
110 Go à 30 jours. `python3 scripts/test-deployment.py` refuse un plafond par
défaut au-delà de 85 Go (200 − 115 Go pour THP2 à 60 jours avec sauvegardes
et marge). Vérifier aussi la taille réelle :
`sh_ 'du -sh /data/thp2'` (THP2) et `shf 'du -sh /data/funrun/storage'`
(stockage des comptes).

Le stockage des comptes refuse aussi d'écrire s'il reste moins de 10 Go libres
sur le disque (`FUNRUN_STORAGE_MIN_FREE_GB`). Si la place libre est juste,
baisser `FUNRUN_STORAGE_DISK_CAP_GB` (étape A5).

**Réseau** (sortant, sur plusieurs jours) :

- contrôle de finalité (`thp2-order`, P4) : **≈ 10 Mo** en tout (≈ 10 Ko
  par requête, 1 à 10 requêtes par heure de données, vers des RPC publics
  gratuits).
  L'ordre complet SQD (≈ 360 Go) n'est plus fait : voir l'annexe.
- `names-from-archives` (P4) : **≈ 430 Go** téléchargés depuis les archives
  PumpAPI pour 30 jours.

### A5. Nouvelles variables — [toi]

**Coolify, ressource funrun** : rien n'est obligatoire, tout a une valeur par
défaut dans le compose. Réglages facultatifs ajoutés par cette version (valeur
par défaut entre parenthèses) :

| Variable | Rôle |
| --- | --- |
| `FUNRUN_EXEC_READ_MS` (30000), `FUNRUN_WORKFLOW_READ_MS` (180000), `FUNRUN_WORKFLOW_READ_MB` (1024) | temps et volume de lecture d'historique (PR #34) |
| `FUNRUN_EXEC_STORAGE_MB` (1024) | stockage lu + écrit par une exécution |
| `FUNRUN_STORAGE_DIR` (`/data/funrun/storage`) | dossier du stockage des comptes ; vide = désactivé |
| `FUNRUN_STORAGE_SHORT_QUOTA_MB` (1024), `FUNRUN_STORAGE_SHORT_TTL_HOURS` (24) | espace `short` |
| `FUNRUN_STORAGE_LONG_QUOTA_MB` (500), `FUNRUN_STORAGE_LONG_TTL_HOURS` (168) | espace `long` |
| `FUNRUN_STORAGE_DURABLE_MB` (50) | espace `durable` (n'expire jamais) |
| `FUNRUN_STORAGE_MAX_OBJECTS` (100000), `FUNRUN_STORAGE_MIN_OBJECT_BYTES` (4096), `FUNRUN_STORAGE_MAX_OBJECT_MB` (64) | bornes par objet |
| `FUNRUN_STORAGE_DISK_CAP_GB` (50), `FUNRUN_STORAGE_MIN_FREE_GB` (10), `FUNRUN_STORAGE_DURABLE_RESERVE_GB` (5) | plafond total (budget disque, A4), place libre minimale, part gardée pour `durable` |
| `FUNRUN_STORAGE_ACCOUNT_IO_MBPS` (64) | débit du stockage d'un compte |
| `FUNRUN_STORAGE_HTTP_PER_ACCOUNT` (4), `FUNRUN_STORAGE_HTTP_GLOBAL` (32), `FUNRUN_STORAGE_HTTP_MIN_KBPS` (64) | requêtes HTTP de stockage en même temps, débit minimal |
| `FUNRUN_SANDBOX_HOLD_MS` (120000), `FUNRUN_ACCOUNT_OPS_PER_SEC` (2000) | partage des sandboxes entre comptes, opérations par seconde d'un compte |
| `FUNRUN_EXEC_EVENT_INPUT_KB` (128) | taille des arguments d'une livraison d'événements, direct ou replay (voir plus bas) |
| `FUNRUN_REPLAY_CONCURRENT` (2), `FUNRUN_REPLAY_GLOBAL` (3), `FUNRUN_REPLAY_PARALLEL` (2) | nombre de replays (2 en cours par compte, 3 en tout) |
| `FUNRUN_REPLAY_MAX_WINDOW_MS` (86400000), `FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS` (3600000), `FUNRUN_REPLAY_MAX_MINTS` (100) | taille d'un replay |
| `FUNRUN_REPLAY_CPU_MS` (600000), `FUNRUN_REPLAY_READ_MB` (8192), `FUNRUN_REPLAY_MAX_DELIVERIES` (250000), `FUNRUN_REPLAY_MAX_EVENTS` (10000000), `FUNRUN_REPLAY_SOURCE_WAIT_MS` (1800000) | budget d'un replay |
| `FUNRUN_REPLAY_MAX_DURATION_MS` (1800000) | durée maximale d'un replay (30 min, attentes comprises) |
| `FUNRUN_REPLAY_FEED_MB` (16), `FUNRUN_REPLAY_FEED_ACCOUNT_MB` (32), `FUNRUN_REPLAY_FEED_WAIT_MS` (120000) | résultats d'un replay en attente de lecture par le client |

**Replays : plus de limite par jour.** L'ancien réglage
`FUNRUN_REPLAY_PER_DAY` (24 replays par compte et par jour) est **supprimé** :
un compte relance autant de replays qu'il veut, 2 à la fois au plus (3 sur
tout le service). S'il avait été posé dans Coolify, l'enlever (il est
ignoré). Un replay est borné par lui-même : 10 min de CPU, 8 Gio de
lectures, 250 000 livraisons, 10 millions d'événements. Les replays sont
≈ 10 fois plus rapides qu'avant (exécutés directement, écritures groupées) ;
l'option `batchSize` des clients les accélère encore jusqu'à ≈ 2×.
Un replay dure aussi **30 min au plus** (attentes comprises) ; il a son
propre espace de stockage (pris sur le quota `short` du compte), et ses
résultats remontent au client au fil de l'eau.

**Webhooks** : les adresses de destination n'acceptent que les ports **443**
et **8443** (HTTPS). Un client qui envoyait vers un autre port doit changer
d'adresse.

**Nouvelle limite d'entrée des livraisons.** Un vrai trade pèse ≈ 2 Ko de
JSON : un lot de 32 fait ≈ 64 Ko et dépassait les 32 Kio d'arguments
(`input_limit` dès la première livraison réelle). Les livraisons
d'événements (direct et replay) ont maintenant leur propre limite, 128 Kio
(× ⌈`batchSize`/32⌉ en replay) ; les appels directs et les travaux
(`ctx.jobs.start`) gardent 32 Kio. `FUNRUN_EXEC_EVENT_INPUT_KB` a un maximum
(≈ 1 500 Kio : une livraison de replay de 1 000 événements doit tenir dans
une trame du sandbox) ; au-delà, funrun refuse de démarrer (journal
`fatal`).

| Variable | Rôle |
| --- | --- |
| `FUNRUN_EXPORT_GLOBAL` (4) | lectures d'export d'historique (`zyrk export`) en même temps, tous comptes (une par compte) |
| `FUNRUN_EXPORT_MAX_HOURS` (48), `FUNRUN_EXPORT_MAX_MB` (64), `FUNRUN_EXPORT_READ_MS` (8000) | taille d'une requête d'export |

**Export : plus de budget par jour.** `FUNRUN_EXPORT_DAILY_MB` et
`FUNRUN_EXPORT_DAILY_READ_S` sont **supprimés** (plus de
`export_budget_exhausted`) ; s'ils avaient été posés dans Coolify, les
enlever (ils sont ignorés). Restent les limites par requête ci-dessus et une
lecture à la fois par compte (`export_busy`). Les volumes exportés restent
mesurés (page admin, `exportBytes`).

**Coolify, gateway** : facultatif, `FUNCTIONS_STORAGE_MAX_MB` (64), à garder
égal à `FUNRUN_STORAGE_MAX_OBJECT_MB`. Les webhooks sortants partent de la
gateway : elle doit pouvoir sortir en HTTPS vers Internet (c'est déjà le cas).

**Convex** (pour la page admin « Fonctions ») — [toi] :

```sh
cd dashboard && npx convex env set --prod GATEWAY_URL https://<adresse publique de la gateway>
```

(sans `/` à la fin). **Toujours `--prod`** dans ces commandes : sans lui,
`npx convex env set` écrit dans le déploiement Convex **de dev** (celui de
`dashboard/.env.local`) et la production ne voit rien. La page a aussi **son propre secret**,
`FUNRUN_ADMIN_SECRET`, avec **la même valeur** dans la gateway et dans Convex.
Le générer une seule fois, le poser des deux côtés, puis l'oublier :

```sh
S=$(openssl rand -hex 32)
cd dashboard && npx convex env set --prod FUNRUN_ADMIN_SECRET "$S"
printf '%s\n' "$S"     # à coller dans Coolify → gateway → variable FUNRUN_ADMIN_SECRET
unset S
```

(différent de `GATEWAY_SYNC_SECRET`, qui reste en place pour la synchro des
clés et de l'usage).

**Convex** (pour le bouton « Copier » des clés API) — [toi] : un nouveau
secret de 32 octets, généré sur ta machine et posé directement, sans le
copier ailleurs :

```sh
cd dashboard && npx convex env set --prod API_KEY_ENCRYPTION_KEY "$(openssl rand -base64 32)"
```

Ne jamais le changer ensuite sans raison : les clés déjà copiables ne le
seraient plus (il faudrait les régénérer). Sans lui, tout marche, mais la copie
après création n'est pas disponible. Les clés créées avant cette version n'ont
pas de copie : leur propriétaire doit cliquer « Régénérer ».

**Secrets** : deux nouveaux, `API_KEY_ENCRYPTION_KEY` (ci-dessus) et
`FUNRUN_ADMIN_SECRET` (page admin « Fonctions », ci-dessus : une seule
valeur, posée dans la gateway **et** dans Convex ; absent ou différent d'un
côté à l'autre, la page admin « Fonctions » casse : « Convex n'est pas
configuré » ou 401 ; le reste marche).

**Gateway, conseillé** : `WEBHOOK_BLOCKED_CIDRS` = nos propres adresses
publiques (IP de Contabo, proxy Coolify), pour qu'un webhook de client ne
puisse pas viser nos serveurs, par exemple `5.189.173.137/32, <IPv6 de
Contabo>/64`. Les plages privées sont déjà bloquées. **Une valeur mal écrite
empêche la gateway de démarrer** : la vérifier, et en cas d'échec du
déploiement de la gateway, l'effacer puis *Redeploy*. Débits facultatifs :
`WEBHOOK_RATE_PER_SEC` (20, par compte), `WEBHOOK_HOST_RATE_PER_SEC` (50, par
hôte de destination).
`FUNCTIONS_TOKEN` (gateway = funrun), `INTERNAL_TOKEN` (rust = funrun) et
`GATEWAY_SYNC_SECRET` restent les mêmes.

**GitHub** : vérifier que la variable `COOLIFY_FUNRUN_UUID` est posée
(*Settings → Secrets and variables → Actions → Variables*, au niveau du dépôt ;
le 10 novembre elle vaut `tliln8mb6jml3mffy3mtu9cy`) et qu'elle est bien
l'UUID de la ressource funrun dans Coolify. **Condition bloquante (A9).** Sans
elle, la CI refuse de déployer (job `deploy` en échec, rien de déployé) :
funrun doit partir avant rust, dans le même job, trop vite pour le faire à la
main entre les deux.

**Mémoire de funrun** : le compose démarre maintenant **4 comptes actifs à la
fois** (`FUNRUN_MAX_SANDBOXES`=4, 2 Gio chacun) dans 9 Go
(`FUNRUN_MEM_LIMIT`). Règle à garder si tu changes ces valeurs :
`FUNRUN_MAX_SANDBOXES` × `FUNRUN_SANDBOX_RSS_BYTES` + 0,5 Go ≤
`FUNRUN_MEM_LIMIT` (plus ≈ 0,3 Go pour `/tmp` et l'orchestrateur ; le
serveur a 23 Go). funrun la vérifie au démarrage et
**refuse de démarrer** si elle n'est pas tenue (journal `fatal`).

- **Durée** : 10 min.
**Clés d'API dans les journaux** : cette PR #42 les bloque aussi côté
gateway (paramètres filtrés, plus de ligne de connexion WebSocket avec
`?api_key=`). Rien à régler.

- **Vérifier** : Coolify affiche les variables ; `npx convex env list --prod` montre
  `GATEWAY_URL`, `API_KEY_ENCRYPTION_KEY` et `FUNRUN_ADMIN_SECRET`.

### A6. Réinstaller le script de vérification sur le serveur — [toi] (root)

La nouvelle version du script connaît le service `thp2-order`. Sans elle, la
CI attend `thp2-order` sans le voir et le déploiement rust échoue (sans rien
casser).

```sh
scp -i ~/.ssh/contabo-vps scripts/coolify-service-status.sh zyrk@5.189.173.137:/tmp/zyrk-deploy-status
ssh -i ~/.ssh/contabo-vps zyrk@5.189.173.137
sudo install -o root -g root -m 755 /tmp/zyrk-deploy-status /usr/local/bin/zyrk-deploy-status
```

- **Durée** : 2 min.
- **Vérifier** : `ls -l /usr/local/bin/zyrk-deploy-status` montre la date du
  jour. La ligne de la clé dans `~zyrk/.ssh/authorized_keys` ne change pas.
- **Si ça échoue** : l'ancien fichier reste (une copie existe déjà :
  `zyrk-deploy-status.bak-funrun`).

### A7. Le nouveau service `thp2-order` — un dossier à créer — [agent, avec ton accord] (droit Docker requis)

Il est dans le compose `rust` (même image, même volume, **monté en lecture
seule** : il n'écrit que le sous-dossier `thp2/order`, monté par-dessus en
écriture avec un `subpath`). Par défaut il fait
seulement le **contrôle de finalité** : pour chaque heure scellée, il demande à
des RPC publics gratuits (PublicNode, puis le RPC public de Solana ; sans clé)
quels slots ont un bloc finalisé, et marque `notFinalized` les trades publiés
depuis un slot sauté (trades fantômes). Priorité basse, au plus un cœur et
1 Go de mémoire. Il a besoin d'une sortie HTTPS vers
`solana-rpc.publicnode.com` et `api.mainnet-beta.solana.com`. Rien à
régler : `ORDER_SOURCE` reste vide (= `finality`), `ORDER_RPC_URLS` vide (=
liste par défaut). Il démarre tout seul avec le nouveau compose (A8).

**Une seule chose à préparer** : Docker refuse un `subpath` qui n'existe pas
encore, et `thp2-order` peut démarrer avant que `thp2-live` crée le dossier.
Le créer une fois (en utilisateur 10001, propriétaire du volume), et vérifier
les versions :

```sh
sh_ 'mkdir -p /data/thp2/order && ls -ld /data/thp2/order'
docker version --format '{{.Server.Version}}'   # 26 ou plus
docker compose version                          # 2.26 ou plus
```

- **Si une version est trop vieille** : ne pas fusionner (le `subpath` ne
  marcherait pas ; `thp2-order` ne démarrerait pas et le déploiement rust
  échouerait).

**Clés d'API des RPC** : si un jour un RPC payant est mis dans
`ORDER_RPC_URLS` (souvent avec la clé dans l'adresse), les journaux de
`thp2-order` n'affichent que le **nom d'hôte**, jamais l'adresse complète :
cette PR #42 bloque les clés d'API dans les journaux.

### A7b. Le nouveau service `thp2-derived` — un dossier à créer — [agent, avec ton accord] (droit Docker requis)

Colonnes pré-décodées de `ctx.compute` (`derived/<heure>/cols.t2`), écrites
par leur propre service du compose `rust`, monté comme `thp2-order` (magasin
en lecture seule, seul `thp2/derived` en écriture). Détails :
[DEPLOY.md](DEPLOY.md#colonnes-pré-décodées-derived).

1. **Créer le dossier, en utilisateur 10001** (Docker refuse un `subpath`
   absent, et un dossier créé par root ne serait pas écrivable par le
   service) :
   `docker run --rm -u 10001:10001 -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data alpine mkdir -p /data/thp2/derived`,
   puis `ls -ld /data/thp2/derived` (propriétaire 10001).
2. Le script de vérification (A6) liste aussi `thp2-derived` : le
   réinstaller avant le merge.
3. **Ordre** : le collecteur de cette version d'abord (même compose). **Ne
   plus jamais revenir à un collecteur plus ancien** sans vider
   `derived/` avant (voir DEPLOY.md).
4. **Rattrapage** : automatique, les heures récentes d'abord, ≈ 25 min de
   CPU pour 30 jours (≈ 50 min pour 60), ≈ 2 Go lus par jour d'heures,
   ≈ 12,5 Go écrits à 30 jours. **Si `upgrade-hours` (P2) n'est pas encore
   fait, arrêter `thp2-derived` dans Coolify (*Stop*) jusqu'à la fin de P2**,
   puis le démarrer : sinon chaque heure est construite deux fois.

- **Vérifier** : journaux de `thp2-derived` (`derived` par heure écrite,
  `derived_fill` par passe) ; `run thp2-derived status /data/thp2` donne
  `current` qui monte jusqu'au nombre d'heures.
- **Si un fichier est abîmé** : rien à faire (refait par `fill`, journal
  `derived_rebuild` ; les lecteurs lisent les blocs en attendant).

**Nouveaux réglages funrun** (facultatifs) : `FUNRUN_EXEC_COMPUTE_MS`
(300000, temps service `ctx.compute` d'une exécution),
`FUNRUN_COMPUTE_DAILY_S` (3600, par compte et par jour),
`FUNRUN_EXPORT_COMPUTE_GLOBAL` (1, `POST /v1/compute` en même temps dans
l'orchestrateur, ≈ 768 MiB estimés chacun : hors de la règle mémoire de
funrun ; passer `FUNRUN_MEM_LIMIT` à `10g` pour l'y faire entrer).

### A8. Recoller les composes dans Coolify — [toi]

Coolify ne lit pas les composes du dépôt : il faut les recopier à la main.

1. Ressource **rust** → *Configuration* → coller le contenu de
   `deploy/rust.compose.yml` (de la branche fusionnée) → *Save*. **Ne pas
   cliquer *Deploy*** : la CI le fera avec la bonne image.
2. Ressource **funrun** → coller `deploy/funrun.compose.yml` → *Save*, sans
   *Deploy*.

- **Durée** : 5 min.
- **Vérifier** : la ressource rust montre quatre services : `thp2-live`,
  `token-api`, `thp2-order`, `thp2-derived`.
- **Si tu as cliqué *Deploy* par erreur** : rien de grave, l'ancienne image
  tourne ; `thp2-order` peut redémarrer en boucle jusqu'au déploiement de la
  nouvelle image.

### A9. Point de contrôle avant le merge — [toi]

**Toutes les cases sont bloquantes** : une case non cochée = ne pas fusionner.

- [ ] A2 : `retention_days` = 30 (et pas de `STOP`)
- [ ] A3 : anciens `RUST_SHA`, `FUNRUN_SHA`, tags gateway et dashboard, anciens composes notés
- [ ] A4 : ≥ 45 Go libres (28 Go pour P2 + 17 Go de sauvegarde), budget de 200 Go respecté
- [ ] A5 : variables posées ; `GATEWAY_URL`, `API_KEY_ENCRYPTION_KEY` et `FUNRUN_ADMIN_SECRET` dans Convex ; `FUNRUN_ADMIN_SECRET` (même valeur) et `WEBHOOK_BLOCKED_CIDRS` dans la gateway
- [ ] A5 : **`COOLIFY_FUNRUN_UUID` posé** et égal à l'UUID de la ressource funrun
- [ ] A6 : script réinstallé
- [ ] A7 : `/data/thp2/order` créé, Docker ≥ 26 et Compose ≥ 2.26
- [ ] A8 : composes recollés, sans *Deploy*
- [ ] P5 : message envoyé aux clients (la veille si possible)
- [ ] A1 : CI verte
- [ ] A10 : sauvegardes faites et testées, **juste avant** de cliquer *Merge*

**Si `COOLIFY_FUNRUN_UUID` ne peut pas être posé** : ne pas fusionner. Ou bien,
seulement si c'est voulu : GitHub → variable `DEPLOY_ENABLED=false`, fusionner
(la CI construit les images sans déployer), déployer funrun à la main
(`scripts/coolify-deploy.sh service <uuid funrun> <sha> FUNRUN_SHA`), attendre
qu'il soit sain, puis rust
(`scripts/coolify-deploy.sh service 6u5xevgcihosduqswjogl2jl <sha> RUST_SHA`),
puis la gateway et le dashboard, et remettre `DEPLOY_ENABLED=true`.

### A10. Sauvegardes et test du retour arrière, juste avant le merge — [toi] (Coolify) + [agent, avec ton accord] (droit Docker requis)

À faire **en dernier**, en **période creuse** (le direct est coupé pendant la
copie de l'index), et fusionner dans la foulée (dans l'heure). Ce sont les
seuls chemins de retour arrière.

**a) L'index THP2 (version 0), collecteur arrêté.**

1. [toi] Coolify → ressource **rust** → service `thp2-live` → *Stop* (l'API
   continue de répondre sur l'historique ; **le direct est coupé**).
2. [agent] Vérifier la place : il faut ≈ 17 Go libres (`df -h /`).
3. [agent] Copie (en root pour installer sqlite, puis le fichier est rendu à
   l'utilisateur 10001 ; la commande s'arrête à la première erreur) :
   ```sh
   sh_root 'apk add -q sqlite >/dev/null && sqlite3 /data/thp2/index.sqlite ".backup /data/index-v0.sqlite" && chown 10001:10001 /data/index-v0.sqlite && ls -l /data/index-v0.sqlite'
   ```
4. [toi] **Redémarrer `thp2-live` dans Coolify (*Start*), que la copie ait
   réussi ou non.** Ne jamais le laisser arrêté pendant qu'on cherche la
   cause d'un échec.

- **Durée** : 5 à 15 min (≈ 16,5 Go à copier) : **direct coupé 5 à 15 min**.
  Le trou de collecte est réparé tout seul depuis les archives de l'heure.
- **Vérifier** : le fichier `/data/index-v0.sqlite` existe, fait ≈ 16 Go et
  appartient à `10001`.
- **Si ça échoue ou est interrompu** : redémarrer `thp2-live` d'abord (étape
  4), puis supprimer le fichier incomplet
  (`sh_root 'rm -f /data/index-v0.sqlite'`), corriger (place, droit Docker) et
  recommencer depuis l'étape 1. Ne pas fusionner sans cette copie.

**b) La base funrun (SQLite).** La nouvelle version passe la base de la
version 2 à la version 6 (la 6 ajoute le budget de calcul `ctx.compute` par
compte et par jour) ; l'ancienne image refuse ensuite de l'ouvrir
(« schema is newer »). **Faire cette copie avant de déployer** : sans elle, pas
de retour arrière de funrun une fois la nouvelle version démarrée, et même avec
elle, revenir en arrière veut dire remettre la copie (on perd ce qui a été écrit
depuis).

```sh
shf 'apk add -q sqlite >/dev/null && sqlite3 /data/funrun/funrun.sqlite ".backup /data/funrun/funrun-v2-backup.sqlite" && ls -l /data/funrun/'
```

- **Durée** : moins d'une minute. Pas besoin d'arrêter funrun (`.backup` fait
  une copie cohérente, même en mode WAL).
- **Si ça échoue** : recommencer ; ne pas fusionner sans cette copie.

**c) Tester le retour arrière sur des copies** — [agent, avec ton accord].
Rien n'est touché dans le magasin en service : on vérifie que les deux
sauvegardes s'ouvrent, ont la bonne version, et que la remise en place
(copie vers un fichier temporaire puis `mv`, `.restore`) marche.

```sh
# Index : intégrité et version 0 de la sauvegarde (≈ 5 à 10 min de lecture).
sh_root 'apk add -q sqlite >/dev/null && sqlite3 -readonly /data/index-v0.sqlite "PRAGMA quick_check; PRAGMA user_version"'
# Funrun : restauration dans une base de test, version 2 attendue, puis nettoyage.
shf 'apk add -q sqlite >/dev/null && cd /data/funrun && rm -f restore-test.sqlite* && sqlite3 restore-test.sqlite ".restore funrun-v2-backup.sqlite" && sqlite3 restore-test.sqlite "PRAGMA integrity_check; PRAGMA user_version" && rm -f restore-test.sqlite*'
```

- **Résultat attendu** : `ok` puis `0` pour l'index ; `ok` puis `2` pour
  funrun.
- **Si ça échoue** : refaire la sauvegarde correspondante (a ou b) ; ne pas
  fusionner.
- **Durée** : 5 à 10 min (le direct tourne pendant ce temps).

---

# Pendant

### P1. Fusionner et laisser la CI déployer, dans cet ordre — [toi]

Cliquer *Merge* sur la PR. La CI fait, dans cet ordre :

1. **funrun** d'abord (l'ancien funrun ne sait pas lire le nouvel index ;
   l'inverse marche). **L'index du direct passe au format v2** (`THPLIVE2`,
   chaque ligne porte sa transaction : `tx`, `withTx`) : le service qui le
   publie (`funrun-live-index`, lancé par funrun) et ceux qui le lisent (les
   bacs à sable de funrun) doivent **redémarrer ensemble**, c'est-à-dire
   redéployer le conteneur funrun en entier (jamais un seul des processus) ;
   un lecteur v1 face à des segments v2, ou l'inverse, ne lit plus le direct.
   Le déploiement de la CI (et tout *Redeploy* de la ressource funrun dans
   Coolify) redémarre bien le conteneur entier ; **ne jamais** relancer à la
   main un seul processus (`docker exec … kill`, redémarrage d'un enfant).
   Au démarrage le publieur efface les segments de l'ancien format. Au
   démarrage, la base funrun passe en version 6 (moins d'une seconde). Tant
   que l'index THP2 n'est pas mis à niveau par rust (étape 2 ci-dessous), les
   lectures d'historique des fonctions répondent `history_unavailable` :
   **de la fin du déploiement funrun à la fin de la mise à niveau rust**, en
   général 5 à 15 min.
2. **rust** (`thp2-live`, `token-api`, `thp2-order`). Au démarrage,
   `thp2-live` met l'index à niveau en **une seule transaction de 20 à 40 s** :
   pendant ce temps l'API répond **503 `storage_busy`** et les clients
   réessaient. Puis il vide `tmp/` (≈ 4 Go rendus) et scelle les nouvelles
   heures avec leur `wallets.t2`.
3. **gateway**, puis **dashboard**.

- **Durée** : 15 à 30 min pour toute la CI.
- **Vérifier** : journaux de `thp2-live` dans Coolify : `tmp_bytes_freed`,
  puis des lignes `"sealed"` avec `wallet_file_bytes`. funrun : `listening
  0.0.0.0:8790`. `thp2-order` : une ligne JSON par heure ordonnée.
- **Si funrun échoue**, la CI s'arrête et **ne déploie pas rust** : rien n'a
  changé côté stockage. Corriger, puis *Re-run failed jobs*.
- **Si rust échoue** : regarder les journaux de `thp2-live`. Une mise à niveau
  interrompue est annulée et refaite au démarrage suivant. **Tant que rust
  n'est pas réparé, les fonctions restent sans historique**
  (`history_unavailable` ; le direct et le reste des fonctions marchent) :
  réparer rust (correctif puis *Re-run failed jobs*), ou faire le retour
  arrière complet (P6), qui remet aussi l'ancien funrun. Ne pas laisser
  durer : prévenir les clients si ça dépasse 30 min.
- **Si `COOLIFY_FUNRUN_UUID` n'est pas posé** : la CI ne déploie rien (job
  `deploy` en échec avant toute étape). Le poser, puis *Re-run failed jobs*.
  Pas de déploiement de funrun à la main pendant que la CI tourne : voir A9.

### Observation (≈ 24 h) — [toi]

**Ne pas lancer P2 tout de suite.** Le début de P2 est le **point de
non-retour** (P6). Avant, laisser tourner la nouvelle version **environ
24 h** :

- les vérifications Ap1 sont faites et bonnes ;
- `thp2-live` scelle chaque heure (`"sealed"` dans ses journaux) ;
- funrun ne montre pas d'`execution_failed` ou de `sandbox_crashed`
  anormaux ; la page `/admin/functions` est verte ;
- pas de plainte de client.

Pendant ces 24 h, les lectures wallet des anciennes heures sont lentes (P5) :
c'est attendu. Si quelque chose ne va pas, c'est le moment du retour arrière
(P6), tant que P2 n'a pas commencé.

### P2. Mettre toutes les heures au nouveau format (`upgrade-hours`) — [agent, avec ton accord] (droit Docker requis)

**Point de non-retour : dès que cette commande démarre**, le retour arrière
simple n'est plus possible (P6). Ne la lancer qu'après l'observation de 24 h,
avec ton accord explicite.

Collecteur et API restent en marche.

```sh
run upgrade-hours /data/thp2 --workers 2
```

- **Durée** : **≈ 9 h 30 avec 2 workers**, ≈ 5 h avec `--workers 4` (si quatre
  cœurs sont libres ; funrun et `thp2-order` en prennent aussi). ≈ 220 Mo de
  mémoire par worker. Lancer dans `tmux` ou `screen` pour survivre à une
  coupure SSH.
- **Place** : ≈ +24 Go.
- **Vérifier** : relancer la même commande ; elle doit afficher
  `"hours_cut": 0`, `"built": 0`, `"hours_remaining": 0`, `"failed": []`.
  Puis une page wallet d'un bot sur 24 h : `workCost` montre
  `walletFileHours` > 0 et peu de `blocksRead`.
- **Si interrompu** (Ctrl-C, coupure, redémarrage) : relancer la même
  commande. Les heures faites sont sautées, une heure à moitié faite est
  refaite. Une heure en erreur est notée (`upgrade_error`, liste `failed`)
  et la passe continue : relancer la commande à la fin.

### P3. Retirer les anciennes tables (`drop-wallet-tables`) — [toi] (Coolify) + [agent, avec ton accord]

1. [toi] Coolify → `thp2-live` → *Stop* (l'API continue).
2. [agent] `run drop-wallet-tables /data/thp2`
3. [toi] Coolify → `thp2-live` → *Start*.

- **Durée** : ≈ 40 s (1 à 2 min au plus). Il faut ≥ 5 Go libres.
- **Vérifier** : la commande finit sans erreur ; l'index fait ≈ 13 Go de
  moins (`sh_ 'ls -l /data/thp2/index.sqlite'`).
- **Si la commande refuse** : elle dit pourquoi (collecteur pas arrêté, heure
  pas passée par P2, `index.sqlite-journal` présent : démarrer puis arrêter
  `thp2-live` une fois, place insuffisante). Rien n'est modifié.
- **Si interrompu** : l'index reste intact ; relancer.
- **Direct coupé 1 à 2 min** (le temps que `thp2-live` est arrêté).
- Après P3, même l'ancienne structure de l'index n'existe plus (le point de
  non-retour, lui, est déjà passé au début de P2).

### P4. Rattrapages de fond — [agent, avec ton accord] (droit Docker requis)

**Noms des tokens** (les heures déjà en prod n'ont pas `name`, `symbol`, `uri`) :

```sh
run names-from-archives /data/thp2
```

- **Durée** : ≈ 720 heures, moins de 2 min de calcul par heure plus le
  téléchargement (≈ 600 Mo par heure, supprimé aussitôt) : compter **1 à 2
  jours**. **≈ 430 Go téléchargés.** Les heures récentes d'abord.
- **Vérifier** : `GET /v1/tokens/<mint>/info` montre `metadata.name` rempli
  pour un token d'une ancienne heure.
- **Si interrompu** : relancer ; une heure déjà faite n'est pas refaite
  (`--force` pour la refaire). Une heure sans archive est sautée.

**Contrôle de finalité** : rien à lancer, `thp2-order` le fait seul depuis
P1. Les heures récentes d'abord (une heure scellée est contrôlée ≈ 1 min
après), puis les 30 jours : **quelques minutes pour les 3 derniers jours,
≈ 10 à 12 h pour les 30 jours** (mesuré le 10 novembre : les ~3 derniers jours sont chez PublicNode, une
requête par heure, quelques secondes ; plus vieux, seul le RPC public de
Solana répond, par paquets de 1 000 slots, ≈ 1 min par heure). Ne pas lancer `history2 order-hours` à la main pendant
qu'il tourne (même verrou : la commande s'arrête en erreur).

- **Vérifier** : journaux de `thp2-order`, une ligne par heure avec
  `stats.not_finalized` (quelques dizaines par heure au plus, souvent 0) et
  `fetch.requests`. Des lignes `finality: … next RPC`
  sont normales pour les vieilles heures (PublicNode n'a que les jours
  récents, le RPC suivant répond).
- **Si interrompu** : il reprend tout seul où il en était.

### P5. Ce que voient les clients pendant ce temps

**Coupures, dans l'ordre, à annoncer aux clients** (message type plus bas) :

| Quand | Quoi | Durée |
| --- | --- | --- |
| A10 a (sauvegarde de l'index, période creuse) | **direct coupé** (flux temps réel, heures récentes) ; l'historique déjà scellé répond | 5 à 15 min |
| P1, de la fin du déploiement funrun à la fin de la mise à niveau rust | **historique des fonctions indisponible** (`history_unavailable`) ; le reste des fonctions marche | 5 à 15 min en général |
| P1, démarrage de rust | **503 `storage_busy`** sur l'API (les clients réessaient) | 20 à 40 s |
| P1, redéploiement de funrun | exécutions en cours relancées, connexions des fonctions coupées | < 1 min |
| P3 (`thp2-live` arrêté) | **direct coupé** | 1 à 2 min |

Autres effets, sans coupure :

- **Plus de quota journalier** : la seule limite de l'API HTTP est **30
  requêtes par seconde par compte** (toutes ses clés), `429 rate_limited`
  avec `Retry-After` (voir DEPLOY.md, « Limite de débit »). L'ordre de
  déploiement gateway / dashboard (Convex) est libre : la nouvelle gateway
  accepte l'ancien instantané, et le nouvel instantané garde `rpm`/`daily`
  pour une ancienne gateway (retour arrière). Tant que l'ancienne gateway
  tourne avec le nouveau Convex, elle applique 1 800 req/min par clé et un
  quota journalier inatteignable.

- **Curseurs de liste** : un curseur déjà donné expire une fois à la
  bascule, puis une fois quand P2 redécoupe son heure (`409
  cursor_expired`) : le client recommence sa pagination.
- **Jusqu'à la fin de P2** : les lectures wallet des **anciennes heures** sont
  **justes mais lentes** (elles parcourent tous les blocs de l'heure) ; sur
  plusieurs heures, un `429 query_work_limit` est possible.
- **Toujours (ordre complet non activé)** : `txIndex`/`eventIndex` sont
  `null` avec `flags: ["unknownNotCovered"]` ; les replays livrent dans
  l'ordre du fournisseur (exact à l'intérieur d'un token) avec
  `orderFallback: true`. Les trades fantômes ont `notFinalized` dès que leur
  heure est contrôlée (les 3 derniers jours en quelques minutes, les 30 jours
  en ≈ 10 à 12 h).
- **Jusqu'à la fin de `names-from-archives`** : `name`, `symbol`, `uri`
  manquent sur les anciennes heures.
- **Fonctions** : les programmes déjà déployés continuent ; les nouvelles
  possibilités (stockage, webhooks, replays, export) sont disponibles tout de
  suite.

**Message type aux clients** (à envoyer la veille, puis un mot à la fin) :

> Bonjour,
>
> Nous mettons à jour l'API d'historique et les fonctions hébergées le
> **<date>** entre **<heure>** et **<heure + 1 h>** (UTC), en période creuse.
> Pendant cette fenêtre :
>
> - le flux en direct sera coupé une fois **5 à 15 min**, puis une seconde
>   fois **1 à 2 min** le lendemain ou le surlendemain ;
> - l'API peut répondre `503 storage_busy` pendant **20 à 40 s** : réessayez
>   (vos clients le font déjà si vous suivez nos exemples) ;
> - les fonctions hébergées n'auront pas accès à l'historique pendant
>   **5 à 15 min** (`history_unavailable`) ; elles continuent de recevoir le
>   direct ;
> - un curseur de pagination déjà donné peut expirer (`409 cursor_expired`) :
>   recommencez la pagination.
>
> Pendant les jours qui suivent, les lectures par wallet sur les anciennes
> heures resteront justes mais plus lentes, et les noms des tokens anciens
> arriveront peu à peu. Nouveautés : stockage pour les fonctions, webhooks,
> replays sans limite par jour, export d'historique.
>
> Merci de votre patience.

### P6. Point de non-retour et retour arrière

**Point de non-retour : le DÉBUT de P2 (`upgrade-hours`)**, pas P3. Dès sa
première heure, P2 redécoupe les heures et les fait pointer vers de nouveaux
fichiers de blocs que l'index sauvegardé (v0) ne connaît pas. P3 ne fait que
retirer les anciennes tables ensuite.

#### Avant P2 : retour arrière complet — [toi] + [agent, avec ton accord]

Dans l'**ordre inverse du déploiement** (déploiement : funrun → rust →
gateway → dashboard). Gateway et dashboard sont compatibles avec l'ancienne
et la nouvelle version : ne les remettre (*Redeploy* de l'ancien tag noté en
A3) que s'ils posent eux-mêmes problème, et alors en premier.

1. [toi] GitHub : `DEPLOY_ENABLED=false` (aucun déploiement automatique
   pendant le retour arrière).
2. [toi] Coolify : **arrêter toute la ressource rust** (les trois services
   `thp2-live`, `token-api`, `thp2-order` : *Stop* de la ressource) **et la
   ressource funrun**. L'API est coupée à partir d'ici.
3. [agent] Remettre l'index : copie vers un fichier temporaire **dans le
   même dossier**, puis `mv` (un remplacement d'un seul coup : jamais un index
   à moitié copié), et supprimer le journal qui appartient au nouvel index :
   ```sh
   sh_ 'cp /data/index-v0.sqlite /data/thp2/index.sqlite.restore && mv /data/thp2/index.sqlite.restore /data/thp2/index.sqlite && rm -f /data/thp2/index.sqlite-journal /data/thp2/index.sqlite-wal /data/thp2/index.sqlite-shm && ls -l /data/thp2/'
   sh_root 'apk add -q sqlite >/dev/null && sqlite3 -readonly /data/thp2/index.sqlite "PRAGMA user_version"'   # attendu : 0
   ```
4. [toi] Remettre l'**ancienne image rust** : coller l'ancien compose rust
   (noté en A3, sans `thp2-order`), mettre l'ancien `RUST_SHA`, *Deploy*.
   Attendre `token-api` sain et `thp2-live` qui tourne.
   Le dossier `/data/thp2/order/` (où la nouvelle version a écrit les
   `order/<heure>/order.t2`) est **laissé tel quel** : l'ancienne version ne
   le lit pas, et une nouvelle version redéployée plus tard revérifie chaque
   fichier contre la révision de son heure (un fichier périmé est refait).
   Ne pas le supprimer : le compose de la nouvelle version a besoin qu'il
   existe (A7).
5. [agent] Remettre la base funrun (funrun **toujours arrêté** ; elle est en
   mode WAL : `.restore` remplace tout proprement, alors qu'un simple `cp`
   laisserait les fichiers `-wal`/`-shm` de la nouvelle base) :
   ```sh
   shf 'apk add -q sqlite >/dev/null && cd /data/funrun && sqlite3 funrun.sqlite ".restore funrun-v2-backup.sqlite" && sqlite3 funrun.sqlite "PRAGMA integrity_check; PRAGMA user_version"'
   ```
   Attendu : `ok` puis **`2`**. Toute autre version : ne pas démarrer funrun,
   recommencer (en dernier recours : supprimer `funrun.sqlite-wal` et
   `funrun.sqlite-shm`, puis `cp funrun-v2-backup.sqlite funrun.sqlite`).
6. [toi] **Seulement ensuite**, l'ancien funrun : coller l'ancien compose
   funrun, mettre l'ancien `FUNRUN_SHA`, *Deploy*. L'ancien publieur efface
   les segments v2 de l'index du direct au démarrage.
7. [toi] Ap1 (vérifications) sur l'ancienne version ; prévenir les clients.
   Laisser `DEPLOY_ENABLED=false` jusqu'au correctif.

- **Durée** : ≈ 30 min (dont ≈ 5 à 15 min de copie de l'index). API coupée
  pendant ce temps.
- **Ce qui est perdu** : les heures scellées par la nouvelle version ne sont
  pas dans la sauvegarde : l'ancien collecteur les réimporte depuis les
  archives. Ce qui a été écrit dans le stockage des comptes, les webhooks et
  les programmes depuis le merge est perdu avec l'ancienne base funrun.

#### Pendant ou après P2 : pas de retour arrière simple

Il n'y en a **pas** de praticable. Ce qu'on fait alors :

1. **Réparer en avant** (le choix normal) : garder la nouvelle version,
   arrêter P2 si c'est lui qui pose problème (Ctrl-C : une heure à moitié
   faite est refaite au prochain lancement), demander un correctif, le
   déployer par la CI, relancer P2. Le collecteur et l'API restent sur la
   nouvelle version, qui sait lire les heures déjà passées et celles pas
   encore passées.
2. **Seulement si la nouvelle version est inutilisable** (dernier recours,
   jamais testé) : retour arrière complet ci-dessus, **plus** retrait avec
   l'ancienne image de toutes les heures déjà redécoupées par P2 (dans le
   doute, toutes :
   `docker run --rm -v "$V":/data --user 10001 <ancienne image> history2 remove-hours /data/thp2 <heure> …`),
   que l'ancien collecteur réimporte depuis les archives PumpAPI : **1 à
   2 jours** sans ces heures et **≈ 430 Go** téléchargés. À décider
   ensemble, pas en urgence.

---

# Après

### Ap1. Vérifications — [agent, avec ton accord] et [toi]

Avec une clé d'API d'un compte de test qui a les fonctions activées
(`K=<clé>`, `API=https://<gateway>`) :

1. **Page admin** [toi] : dashboard → `/admin/functions`. Bandeau vert
   « funrun répond ». La section « Stockage, webhooks, replays, exports »
   apparaît.
2. **Lecture wallet et token avec ordre et marché** : une fonction de test qui
   lit `ctx.data.walletTrades(w, { withOrder: true, withMarket: true })` et
   `ctx.data.tokenTrades(mint, { withOrder: true, withMarket: true })` sur
   24 h. Attendu : réponse en moins d'une seconde pour un bot actif, colonnes
   `order` et `market` présentes.
3. **Webhooks** :
   ```sh
   npx zyrk webhook set https://<ton récepteur>     # garde le secret affiché
   npx zyrk webhook test
   npx zyrk webhook deliveries
   ```
   Attendu : le récepteur reçoit un POST signé (`x-zyrk-signature`) ;
   `deliveries` montre un statut 2xx.
4. **Stockage par HTTP** :
   ```sh
   echo 'a,b' > /tmp/t.csv
   curl -sf -X PUT -H "authorization: Bearer $K" -H 'content-type: text/csv' --data-binary @/tmp/t.csv "$API/v1/functions/storage/short/test/t.csv"
   curl -sf -H "authorization: Bearer $K" "$API/v1/functions/storage/short/test/t.csv"
   curl -sf -H "authorization: Bearer $K" "$API/v1/functions/storage/usage"
   curl -sf -X DELETE -H "authorization: Bearer $K" "$API/v1/functions/storage/short/test/t.csv"
   ```
   Attendu : `a,b`, puis l'usage, puis 204.
5. **Un replay** : `client.replay("<programme>", { subscription: { function,
   trigger: { kind: "trade", mint } }, sinceMs, untilMs, speed: "max" })` sur
   une heure récente, puis `client.replayStatus(id)` jusqu'à
   `"status": "succeeded"`.
6. **Infos d'un token** : `GET $API/v1/tokens/<mint>/info` répond en moins de
   20 ms.
7. **Trades fantômes** : `sh_ 'ls /data/thp2/order/*/order.t2 | wc -l'` ≈ le
   nombre d'heures gardées (≈ 720) ≈ 12 h après P1 ; journaux de
   `thp2-order` sans `failed` qui reste au-dessus de 0. Une lecture
   `withOrder: true` sur une heure scellée montre `order.flags`
   `unknownNotCovered` presque partout, `notFinalized` sur quelques lignes.

- **Si une vérification échoue** : noter la réponse exacte et demander à un
  agent. Les autres services ne sont pas touchés.

### Ap2. Surveillance — [toi]

- **Page admin `/admin/functions`** : à ouvrir une fois par jour la première
  semaine. Rouge = funrun ou gateway injoignable. Regarder la file des
  webhooks (messages en attente ou échoués), le stockage total par rapport au
  plafond, les replays en cours.
- **Journaux Coolify** : `thp2-live` (`"sealed"` chaque heure),
  `thp2-order` (une ligne par heure, `failed` à 0), funrun (`execution_failed`,
  `sandbox_crashed`, `storage_full`).
- **Place disque** : `df -h /` une fois par jour pendant les rattrapages
  (P2 et P4).
- Il n'y a **aucune alerte automatique**.

### Ap3. Nettoyage — [agent, avec ton accord] (droit Docker requis)

1. **Restes de `tmp/` (4 Go)** : normalement supprimés au premier démarrage.
   Vérifier : `sh_ 'du -sh /data/thp2/tmp'`. S'il reste des dossiers
   `2026-10-07-*`, collecteur arrêté :
   `sh_ 'rm -rf /data/thp2/tmp/2026-10-07-*'`.
2. **Anciennes tables wallet** : retirées par P3. La sauvegarde de l'index ne
   sert plus après P3 (seulement au retour arrière de dernier recours, P6) :
   `sh_ 'rm /data/index-v0.sqlite'` (≈ 16,5 Go rendus).
3. **Sauvegarde de la base funrun** : la garder une semaine, puis
   `shf 'rm /data/funrun/funrun-v2-backup.sqlite'`.
4. **Ancienne ressource « functions » `msql5jwwbf9hxv9muzem1jvw`** [toi] :
   au moins **une semaine** après une mise en production sans souci, la
   supprimer dans Coolify **avec son volume**. Avant, vérifier que plus aucun
   client n'a besoin d'un programme SDK 0.1.

### Ap4. Passer à 60 jours (plus tard, séparément) — [agent, avec ton accord]

À ne faire qu'**après** la fin de P2 et P3.

1. **Condition bloquante : THP2 à 60 jours + stockage des comptes ≤ 200 Go**
   (budget, A4). THP2 à 60 jours fait ≈ 110 Go ; il reste donc ≈ 85 Go au plus
   pour le stockage des comptes et les sauvegardes. Avant de changer la
   rétention :
   - `sh_ 'du -sh /data/thp2'` et `shf 'du -sh /data/funrun/storage'` :
     noter les deux tailles réelles ;
   - vérifier que `FUNRUN_STORAGE_DISK_CAP_GB` vaut **85 au plus** (défaut
     50) dans Coolify (ressource funrun) — moins si des sauvegardes restent
     sur le même disque ;
   - vérifier 110 + plafond + sauvegardes ≤ 200. Sinon, ne pas passer à 60
     jours.
2. Par paliers pour limiter l'attente :
   `sh_ 'echo 45 > /data/thp2/live/retention_days'`, attendre la fin du
   rattrapage, puis `echo 60`. 60 est le maximum (une valeur plus grande est
   ramenée à 60).
3. **Pendant ce rattrapage** (≈ 7 h pour 30 jours de plus avec 5 workers),
   les heures du direct ne sont pas scellées : au-delà des 6 heures ouvertes
   les plus récentes, les plus anciennes ne sont plus servies jusqu'à la fin.
   Le faire en période creuse.
4. Ensuite `thp2-order` contrôle la finalité de ces heures (quelques
   minutes) et `run names-from-archives /data/thp2` peut ajouter leurs noms
   (≈ 430 Go).

- **Si interrompu** : reprise automatique au redémarrage.
- **Revenir à 30** : `echo 30` ; les jours au-delà sont supprimés pour de bon.

### Ap5. Donner une clé d'API au client et activer les fonctions — [toi]

1. Le client se connecte une première fois au dashboard (son compte est alors
   créé).
2. Toi, dans le dashboard → page **admin** (`/admin`) → la ligne de son
   e-mail : activer le compte (bouton d'action de la colonne « Actions »),
   régler ses limites si besoin, puis cocher **« Fonctions hébergées »**. La
   gateway prend le changement en quelques secondes.
3. Le client crée lui-même sa clé dans **« Clés et consommation »**
   (`/dashboard`) ; elle ne s'affiche qu'une fois.
4. Lui envoyer : l'adresse de l'API et le lien vers `/llms.txt` de la gateway
   (documentation pour son agent).
5. Vérifier : le client déploie un programme (`npx zyrk deploy`) ; son compte
   apparaît sur `/admin/functions`.

### Ap6. Risques encore ouverts

- **RPC publics gratuits** : sans garantie. S'ils refusent tous pendant
  15 min, l'heure est reprise à la passe suivante ; rien d'autre ne casse
  (les heures non contrôlées restent `unknownNotCovered`, sans marque de
  trade fantôme). Un autre RPC se met dans `ORDER_RPC_URLS`.
- **Compteur d'usage de la gateway** : gardé en mémoire et écrit sur le
  disque une fois par seconde ; un crash de la gateway perd au plus la
  dernière seconde de comptage.
- **rustup cassé sur la machine de développement** : `cargo` n'est pas dans le
  `PATH` ; les outils sont dans `~/.rustup/toolchains/*/bin`. À réinstaller
  (`rustup self uninstall` puis l'installeur officiel) avant le prochain
  travail Rust sur cette machine. Sans effet sur la production.

---

# Annexe : ordre complet de la chaîne avec SQD (optionnel)

Pas nécessaire pour cette mise en production : l'ordre à l'intérieur d'un
token est déjà exact, et les trades fantômes sont marqués par le contrôle de
finalité. À activer seulement si un client a besoin de l'ordre **entre**
tokens d'un même slot (`txIndex`, `eventIndex`).

- **Activer** : dans Coolify, compose `rust`, variable `ORDER_SOURCE=sqd`,
  redéployer. `thp2-order` refait alors chaque heure avec l'ordre complet (les
  heures récentes d'abord) ; revenir à vide pour repasser en finalité seule
  (les heures déjà ordonnées gardent leur ordre).
- **Durée** : 270 à 340 s par heure selon les refus du portail : **≈ 2,2 à
  2,8 jours** pour 30 jours, puis en continu.
- **Réseau** : réponses zstd, sans signatures quand les lignes n'en ont pas
  besoin : ≈ 0,5 Go par heure de données : **≈ 360 Go** pour 30 jours, puis
  ≈ 12 Go par jour. Vérifier le quota de trafic Contabo. Sortie HTTPS vers `portal.sqd.dev`.
- **Conditions d'usage** : la page de tarifs de SQD présente le portail
  public gratuit comme réservé à l'évaluation, **non commercial** (≈ 50 Mo par
  mois). Pour un usage commercial, prendre une offre payante SQD. Il peut être
  bridé ou coupé sans préavis ; rien d'autre ne casse alors.
- **Vérifier** : journaux de `thp2-order`, `known` proche de `rows`.
- **Plus tard** : la réception de nos propres shreds (branche
  `feat/order-own-shreds`) est **en pause**, gardée pour plus tard.

# Version suivante : adresses en clair dans les trames

## Adresses en clair dans les trames (fin des lectures dans `addrs.bin`)

### Ce qui change

Avant, une trame de `blocks*.t2` ou de `wallets.t2` gardait pour chaque
adresse un numéro, et la vraie adresse se trouvait dans `addrs.bin`. Une
lecture à froid devait donc aller chercher chaque adresse dans ce fichier, une
par une : sur le token le plus actif, 59 s sur 88 s.

Maintenant, les trames gardent l'adresse elle-même (32 octets). Une lecture
n'a plus besoin de `addrs.bin`.

- Les nouvelles heures (scellement du collecteur) sont écrites ainsi tout de
  suite.
- Les heures déjà stockées sont réécrites par la recompression de fond qui
  existe déjà (une heure à la fois, priorité basse, plus ancienne d'abord).
  Une heure réécrite a un fichier `blocks-i19-<n>.t2`. Les anciennes heures
  froides (`blocks-z19-<n>.t2`) ne sont plus considérées comme finies : la
  recompression les reprend d'elle-même. Il n'y a rien à lancer.
- Les numéros restent utilisés là où il le faut : `token_days`, l'annuaire
  et les postings de `wallets.t2`, la table `keys`.
- Le lecteur n'a pas changé : il lisait déjà les deux formes. On peut revenir
  à l'ancien binaire à tout moment, il lit les heures réécrites (voir
  « Retour en arrière » pour ce que ça coûte).

### Place sur le disque

Mesuré en prod sur 15 heures (zstd 19) : les blocs prennent +32,6 %,
`wallets.t2` +10,7 %. Aujourd'hui, à 30 jours, l'historique fait 51 Go en
tout : blocs 27,2 Go, `wallets.t2` 22,6 Go, index 2,35 Go, `addrs.bin`
0,64 Go. Les chiffres « historique (total) » ci-dessous comptent tout cela.

| | avant (30 j) | après (30 j) | après (60 j) |
|---|---|---|---|
| blocs | 27,2 Go | ~36,1 Go | ~72 Go |
| `wallets.t2` | 22,6 Go | ~25,0 Go | ~50 Go |
| historique (total) | 51 Go | ~62 Go | ~124 Go |
| + stockage funrun (plafond) | 50 Go | 50 Go | 50 Go |
| **total** | **~101 Go** | **~112 Go** | **~174 Go** |

À 30 jours (la prod), il reste une large marge : ~112 Go sur 200 Go
(+~11 Go par rapport à aujourd'hui).

À 60 jours, ce n'est **pas garanti**. Les heures récentes sont plus grosses
que la moyenne : le 9 novembre, environ 50 Mo de blocs + 43 Mo de
`wallets.t2` par heure. Si tout un mois ressemblait à ça, 60 jours feraient
~160 Go d'historique, + 50 Go de funrun = **~210 Go, au-dessus des 200 Go**.
Surveiller la place avant d'allonger la durée de garde.

Pendant la migration, chaque heure en cours de réécriture a son ancien et
son nouveau fichier en même temps, pendant quelques minutes (une heure à la
fois avec le collecteur seul, 4 à la fois avec la conversion rapide
ci-dessous, soit environ 300 Mo). Il faut environ **1 Go libre** en plus de
la croissance finale (**+11 Go à 30 jours**). Vérifier avant :

```sh
df -h "$(sudo docker volume inspect -f '{{ .Mountpoint }}' 6u5xevgcihosduqswjogl2jl_thp2-data)"
```

### Durée

Mesuré : **60 à 90 s par heure** sur un seul fil, au niveau zstd 19.

- **Sans rien faire** : le collecteur réécrit une heure à la fois, en fond,
  seulement quand il est à jour. Pour 30 jours (720 heures), compter **1 à
  2 jours**.
- **Avec la conversion rapide** (`upgrade-hours --workers 4`, ci-dessous) :
  720 × 60-90 s ÷ 4 ≈ 3 à 4,5 h de calcul. Avec le disque irrégulier, la
  basse priorité et le rattrapage des noms qui peut tourner en même temps,
  compter **environ 4 à 6 heures**.

Pourquoi 4 : la machine a 8 cœurs. Il en reste 4 pour le collecteur, l'API et
le rattrapage des noms. Chaque fil prend environ 220 Mo de mémoire (moins de
1 Go pour 4, sur ~14 Go libres). Plus de fils irait à peine plus vite : le
disque devient la limite.

### Étapes

1. Déployer le nouveau binaire comme d'habitude (`history2`, `token-api`).
   La recompression de fond du collecteur démarre seule (une heure à la
   fois). On peut s'arrêter là.
2. Avant la conversion rapide, mettre en pause le rattrapage des noms (il
   prend lui aussi du disque et du processeur) :

   ```sh
   sudo docker stop names-backfill
   ```

   Le relancer à la fin (étape 5).
3. **Facultatif, pour aller beaucoup plus vite** : lancer la conversion
   rapide, **collecteur laissé en marche**. Remplacer `<sha du merge>` par le
   commit fusionné (l'image que la CI a publiée) :

   ```sh
   sudo docker run -d --rm --name upgrade-inline \
     -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data --user 10001 \
     ghcr.io/johannc-dev/token-history-rust:<sha du merge> \
     history2 upgrade-hours /data/thp2 --workers 4
   ```

   `-d` et `--name` : le travail continue même si la connexion SSH coupe.
   Pendant qu'elle tourne, le collecteur ne réécrit plus d'heure lui-même
   (même verrou, `live/build-wallet-files.lock`) : jamais deux réécritures
   de la même heure. Si le collecteur est justement en train d'en réécrire
   une au lancement, la commande attend qu'il finisse (au plus 10 min, ligne
   `{"waiting_for": ...}` dans le journal). C'est voulu : la recompression de
   fond du collecteur reste en pause tant que `upgrade-hours` tourne.

   **Vérifier la mémoire avant de mettre 4 fils.** Une heure très active
   prend plus de mémoire que la moyenne. Le plus sûr : lancer d'abord la même
   commande avec `--workers 1`, regarder la mémoire quelques minutes, puis
   l'arrêter (`sudo docker stop upgrade-inline`) et la relancer avec
   `--workers 4` (elle reprend où elle en était). Pour regarder la mémoire :

   ```sh
   sudo docker stats upgrade-inline
   ```

   Colonne `MEM USAGE` : à 4 fils, elle doit rester bien en dessous de la
   mémoire libre de la machine (`free -h`). Sinon, rester à 1 ou 2 fils.
4. Suivre l'avancement :

   ```sh
   sudo docker logs --tail 3 upgrade-inline            # dernières lignes
   sudo docker logs -f upgrade-inline 2>&1 | grep upgraded   # en continu
   ```

   Une ligne par heure : `"upgraded": "<heure>"`, `"done": 37, "todo": 720`
   (37 heures faites sur 720), et `"recompressed"` avec la taille avant/après.
   À la fin, une ligne de bilan avec `"hours_remaining": 0`, puis le
   conteneur s'arrête et disparaît seul (`--rm`). On peut aussi compter les
   heures froides qui restent :

   ```sh
   sudo docker run --rm -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data:ro alpine:3.22 sh -ec \
     'apk add -q sqlite >/dev/null && sqlite3 -readonly /data/thp2/index.sqlite "SELECT count(*) FROM hours WHERE blocks_file NOT LIKE 'blocks-i19%' AND (hour+1)*3600000 <= strftime('%s','now')*1000 - 48*3600000"'
   ```

   (Lecture seule : le volume est monté en `:ro`.) Le chiffre descend
   jusqu'à 0.
5. À la fin, relancer le rattrapage des noms :

   ```sh
   sudo docker start names-backfill
   ```
6. Si elle est interrompue (redémarrage, `docker stop upgrade-inline`, panne) :
   relancer **la même commande**. Elle reprend où elle en était (les heures
   déjà faites sont sautées). Une deuxième lancée quand tout est fait ne
   change rien et affiche `"hours_remaining": 0`. Si elle dit
   `another upgrade-hours is running` : une autre tourne déjà
   (`sudo docker ps`), attendre ou l'arrêter.

### Si ça s'arrête au milieu

Rien n'est perdu. Une heure est réécrite dans un nouveau fichier, vérifiée,
puis l'index bascule en une seule petite transaction, et l'ancien fichier
est supprimé ensuite. Après un crash, l'heure lit soit l'ancien fichier, soit
le nouveau. Les fichiers temporaires laissés sont nettoyés au démarrage. Une
heure qui échoue est notée dans le journal (`recompression_error`) et
réessayée plus tard ; les suivantes continuent.

### Retour en arrière

Redéployer l'ancien binaire. C'est sans danger : il lit les adresses en
clair et le nouveau `wallets.t2`, rien n'est perdu, il ne faut rien défaire.

Mais ça coûte du travail pour rien : l'ancien binaire ne reconnaît pas
`blocks-i19` comme « fini ». Il recompresse donc une fois de plus chaque
heure déjà convertie, et peut reconstruire certains `wallets.t2` sans
raison (il compare les fichiers octet par octet). Compter des heures de
processeur et de disque, sans perte de données.
