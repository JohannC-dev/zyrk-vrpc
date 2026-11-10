# Guide de mise en production : funrun v2 + stockage THP2 v2

Ce guide met en production la PR d'intégration « funrun v2 + THP2 storage v2 »
(PR #34, #35, #38, #36, #37, #39, #40 et #41 réunies). Il est écrit pour être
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
| Avant (A1 à A9) | sauvegardes, variables, composes | ≈ 1 h |
| P1 | merge, CI, déploiement | 15 à 30 min |
| P2 | `upgrade-hours` | quelques heures |
| P3 | `drop-wallet-tables` | quelques minutes |
| P4 | contrôle de finalité (`thp2-order`, seul) | **minutes** pour les 3 derniers jours, ≈ 10 à 12 h pour les 30 jours, en fond |
| P4 | noms des tokens (`names-from-archives`) | 1 à 2 jours, en fond |
| Après (Ap1 à Ap5) | vérifications, nettoyage | ≈ 1 h |

L'ordre complet de la chaîne (SQD, 2 à 3 jours et ≈ 360 Go) **n'est
plus sur le chemin** : il est décrit à part, en annexe, et reste optionnel.

## Raccourcis utilisés dans ce guide

Sur le serveur Contabo (`ssh -i ~/.ssh/contabo-vps zyrk@5.189.173.137`), avec
un compte qui a le droit d'utiliser Docker :

```sh
V=6u5xevgcihosduqswjogl2jl_thp2-data          # volume THP2 (vérifier : docker volume ls | grep thp2-data)
IMG=ghcr.io/johannc-dev/token-history-rust:<sha du merge>   # nouvelle image Rust
run() { docker run --rm -v "$V":/data --user 10001 "$IMG" history2 "$@"; }
sh_() { docker run --rm -v "$V":/data --user 10001 alpine sh -c "$1"; }
```

`<sha du merge>` : les 40 caractères du commit de merge sur `main` (visible sur
GitHub). Tant que l'image neuve n'existe pas (avant le merge), `sh_` suffit.

---

# Avant

### A1. Fusionner seulement quand la CI est verte — [toi]

- **Où** : GitHub → *Pull requests* → « funrun v2 + THP2 storage v2:
  integration ».
- **Quoi** : vérifier que toutes les vérifications sont vertes (`changes`,
  `rust`, `funrun`, `gateway`, `sdk`, `dashboard`). Ne pas fusionner les PR
  #34 à #41 une par une : elles sont toutes dans celle-ci, et les fermer après.
- **Attention** : le merge **déclenche le déploiement** (la CI construit les
  images puis déploie funrun, puis rust, puis la gateway, puis le dashboard).
  Toutes les étapes A2 à A9 doivent donc être faites **avant** de cliquer
  *Merge*.
- **Durée** : 1 min (plus l'attente de la CI, 5 à 20 min).
- **Si ça échoue** : ne pas fusionner ; demander à un agent de corriger la CI.

### A2. Bloquer la rétention à 30 jours — [agent, avec ton accord] (droit Docker requis)

C'est **le plus important** : si le fichier `live/retention_days` contient une
autre valeur, la nouvelle version l'applique dès son démarrage. Une valeur
plus petite **supprime pour de bon** les jours plus anciens ; une valeur plus
grande lance un gros rattrapage qui gêne l'étape P2.

```sh
sh_ 'cat /data/thp2/live/retention_days 2>/dev/null; echo 30 > /data/thp2/live/retention_days; cat /data/thp2/live/retention_days'
```

- **Résultat attendu** : la dernière ligne affiche `30`.
- **Durée** : quelques secondes.
- **Si ça échoue** : ne pas fusionner. Un « permission denied » veut dire que
  le compte n'a pas le droit Docker.

### A3. Sauvegardes — [toi] (Coolify) puis [agent, avec ton accord]

Trois choses à sauvegarder.

**a) L'index THP2 (version 0), collecteur arrêté.** C'est le seul chemin de
retour arrière du stockage.

1. [toi] Coolify → ressource **rust** → service `thp2-live` → *Stop* (l'API
   peut continuer de tourner).
2. [agent] Vérifier la place : il faut ≈ 17 Go libres (`df -h /`).
3. [agent] Copie :
   ```sh
   sh_ 'apk add -q sqlite >/dev/null; sqlite3 /data/thp2/index.sqlite ".backup /data/index-v0.sqlite" && ls -l /data/index-v0.sqlite'
   ```
4. [toi] Redémarrer `thp2-live` dans Coolify (*Start*).

- **Durée** : 5 à 15 min (≈ 16,5 Go à copier).
- **Vérifier** : le fichier `/data/index-v0.sqlite` existe et fait ≈ 16 Go.
- **Si interrompu** : supprimer le fichier incomplet
  (`sh_ 'rm -f /data/index-v0.sqlite'`) et recommencer. Le collecteur arrêté
  laisse un trou de collecte, réparé tout seul depuis les archives de l'heure.

**b) La base funrun (SQLite).** La nouvelle version passe la base de la
version 2 à la version 5 ; l'ancienne image refuse ensuite de l'ouvrir
(« schema is newer »). Sans cette copie, pas de retour arrière de funrun.

```sh
F=<uuid funrun>_funrun-data        # docker volume ls | grep funrun-data
docker run --rm -v "$F":/data/funrun alpine sh -c 'apk add -q sqlite >/dev/null; sqlite3 /data/funrun/funrun.sqlite ".backup /data/funrun/funrun-v2-backup.sqlite" && ls -l /data/funrun/'
```

- **Durée** : moins d'une minute. Pas besoin d'arrêter funrun (`.backup` fait
  une copie cohérente).
- **Si ça échoue** : recommencer ; ne pas fusionner sans cette copie.

**c) Le volume qui portera le stockage `durable`.** Le stockage des comptes
(`ctx.storage`, dont l'espace `durable` qui n'expire jamais) sera dans le
**même volume** `funrun-data`, dossier `/data/funrun/storage`. Il est vide
aujourd'hui : rien à copier maintenant. Mais à partir de la mise en
production, **ce volume contient des données de clients à garder** : l'ajouter
aux sauvegardes régulières du serveur (au minimum : `funrun.sqlite` avec
`.backup`, et le dossier `storage/` copié funrun arrêté).

### A4. Place disque et réseau — [agent, avec ton accord] (lecture seule)

```sh
df -h /
```

Le 10 novembre : 363 Go libres sur 436 Go. Il faut au moins :

| Pour quoi | Place |
| --- | --- |
| Sauvegarde de l'index (A3 a) | ≈ 17 Go, rendus après P3 |
| Mise à niveau de l'index au démarrage | ≈ 4 Go temporaires |
| `upgrade-hours` (P2) | **≥ 28 Go libres** (+24 Go qui restent) |
| `drop-wallet-tables` (P3) | ≥ 5 Go temporaires |
| Stockage des comptes (plafond par défaut) | jusqu'à 100 Go (`FUNRUN_STORAGE_DISK_CAP_GB`) |
| THP2 à 30 jours, une fois tout fini | ≈ 55 Go |

Le stockage des comptes refuse d'écrire au-delà de son plafond (100 Go) ou s'il
reste moins de 10 Go libres sur le disque. Si la place libre est juste,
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
| `FUNRUN_STORAGE_DISK_CAP_GB` (100), `FUNRUN_STORAGE_MIN_FREE_GB` (10) | plafond total et place libre minimale |
| `FUNRUN_EXEC_EVENT_INPUT_KB` (128) | taille des arguments d'une livraison d'événements, direct ou replay (voir plus bas) |
| `FUNRUN_REPLAY_CONCURRENT` (2), `FUNRUN_REPLAY_GLOBAL` (3), `FUNRUN_REPLAY_PARALLEL` (2) | nombre de replays (2 en cours par compte, 3 en tout) |
| `FUNRUN_REPLAY_MAX_WINDOW_MS` (86400000), `FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS` (3600000), `FUNRUN_REPLAY_MAX_MINTS` (100) | taille d'un replay |
| `FUNRUN_REPLAY_CPU_MS` (600000), `FUNRUN_REPLAY_READ_MB` (8192), `FUNRUN_REPLAY_MAX_DELIVERIES` (250000), `FUNRUN_REPLAY_MAX_EVENTS` (10000000), `FUNRUN_REPLAY_SOURCE_WAIT_MS` (1800000) | budget d'un replay |

**Replays : plus de limite par jour.** L'ancien réglage
`FUNRUN_REPLAY_PER_DAY` (24 replays par compte et par jour) est **supprimé** :
un compte relance autant de replays qu'il veut, 2 à la fois au plus (3 sur
tout le service). S'il avait été posé dans Coolify, l'enlever (il est
ignoré). Un replay est borné par lui-même : 10 min de CPU, 8 Gio de
lectures, 250 000 livraisons, 10 millions d'événements. Les replays sont
≈ 10 fois plus rapides qu'avant (exécutés directement, écritures groupées) ;
l'option `batchSize` des clients les accélère encore jusqu'à ≈ 2×.

**Nouvelle limite d'entrée des livraisons.** Un vrai trade pèse ≈ 2 Ko de
JSON : un lot de 32 fait ≈ 64 Ko et dépassait les 32 Kio d'arguments
(`input_limit` dès la première livraison réelle). Les livraisons
d'événements (direct et replay) ont maintenant leur propre limite, 128 Kio
(× ⌈`batchSize`/32⌉ en replay) ; les appels directs et les travaux
(`ctx.jobs.start`) gardent 32 Kio.

| Variable | Rôle |
| --- | --- |
| `FUNRUN_EXPORT_DAILY_MB` (4096), `FUNRUN_EXPORT_DAILY_READ_S` (1800), `FUNRUN_EXPORT_GLOBAL` (4) | export d'historique (`zyrk export`) par compte et par jour |
| `FUNRUN_EXPORT_MAX_HOURS` (48), `FUNRUN_EXPORT_MAX_MB` (64), `FUNRUN_EXPORT_READ_MS` (8000) | taille d'une requête d'export |

**Coolify, gateway** : facultatif, `FUNCTIONS_STORAGE_MAX_MB` (64), à garder
égal à `FUNRUN_STORAGE_MAX_OBJECT_MB`. Les webhooks sortants partent de la
gateway : elle doit pouvoir sortir en HTTPS vers Internet (c'est déjà le cas).

**Convex** (pour la page admin « Fonctions ») — [toi] :

```sh
cd dashboard && npx convex env set GATEWAY_URL https://<adresse publique de la gateway>
```

(sans `/` à la fin). `GATEWAY_SYNC_SECRET` est déjà en place des deux côtés.

**Convex** (pour le bouton « Copier » des clés API) — [toi] : un nouveau
secret de 32 octets, généré sur ta machine et posé directement, sans le
copier ailleurs :

```sh
cd dashboard && npx convex env set API_KEY_ENCRYPTION_KEY "$(openssl rand -base64 32)"
```

Ne jamais le changer ensuite sans raison : les clés déjà copiables ne le
seraient plus (il faudrait les régénérer). Sans lui, tout marche, mais la copie
après création n'est pas disponible. Les clés créées avant cette version n'ont
pas de copie : leur propriétaire doit cliquer « Régénérer ».

**Secrets** : aucun autre nouveau que `API_KEY_ENCRYPTION_KEY`. `FUNCTIONS_TOKEN` (gateway = funrun),
`INTERNAL_TOKEN` (rust = funrun) et `GATEWAY_SYNC_SECRET` restent les mêmes.

**GitHub** : vérifier que la variable `COOLIFY_FUNRUN_UUID` (environnement
`production`) est bien posée, sinon la CI ne déploie pas funrun et il faut le
faire à la main **avant** l'image Rust (voir P1).

- **Durée** : 10 min.
- **Vérifier** : Coolify affiche les variables ; `npx convex env list` montre
  `GATEWAY_URL` et `API_KEY_ENCRYPTION_KEY`.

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

### A7. Le nouveau service `thp2-order` — rien à créer

Il est dans le compose `rust` (même image, même volume). Par défaut il fait
seulement le **contrôle de finalité** : pour chaque heure scellée, il demande à
des RPC publics gratuits (PublicNode, puis le RPC public de Solana ; sans clé)
quels slots ont un bloc finalisé, et marque `notFinalized` les trades publiés
depuis un slot sauté (trades fantômes). Priorité basse, au plus un cœur et
1 Go de mémoire. Il a besoin d'une sortie HTTPS vers
`solana-rpc.publicnode.com` et `api.mainnet-beta.solana.com`. Rien à
régler : `ORDER_SOURCE` reste vide (= `finality`), `ORDER_RPC_URLS` vide (=
liste par défaut). Il démarre tout seul avec le nouveau compose (A8).

### A8. Recoller les composes dans Coolify — [toi]

Coolify ne lit pas les composes du dépôt : il faut les recopier à la main.

1. Ressource **rust** → *Configuration* → coller le contenu de
   `deploy/rust.compose.yml` (de la branche fusionnée) → *Save*. **Ne pas
   cliquer *Deploy*** : la CI le fera avec la bonne image.
2. Ressource **funrun** → coller `deploy/funrun.compose.yml` → *Save*, sans
   *Deploy*.

- **Durée** : 5 min.
- **Vérifier** : la ressource rust montre trois services : `thp2-live`,
  `token-api`, `thp2-order`.
- **Si tu as cliqué *Deploy* par erreur** : rien de grave, l'ancienne image
  tourne ; `thp2-order` peut redémarrer en boucle jusqu'au déploiement de la
  nouvelle image.

### A9. Point de contrôle avant le merge — [toi]

- [ ] A2 : `retention_days` = 30
- [ ] A3 : `index-v0.sqlite` et `funrun-v2-backup.sqlite` existent, `thp2-live` redémarré
- [ ] A4 : ≥ 28 Go libres (en plus des 17 Go de sauvegarde)
- [ ] A5 : variables posées, `GATEWAY_URL` dans Convex
- [ ] A6 : script réinstallé
- [ ] A8 : composes recollés, sans *Deploy*
- [ ] A1 : CI verte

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
   Au démarrage le publieur efface les segments de l'ancien format. Au démarrage, la base funrun passe en version 5 (moins
   d'une seconde). Tant que l'index THP2 n'est pas mis à niveau, ses lectures
   d'historique répondent `history_unavailable` (quelques minutes).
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
  interrompue est annulée et refaite au démarrage suivant. Retour arrière
  possible, voir P6.
- **Si `COOLIFY_FUNRUN_UUID` n'est pas posé** : déployer funrun à la main
  **avant** que l'image Rust parte :
  `scripts/coolify-deploy.sh service <uuid funrun> <sha> FUNRUN_SHA`.

### P2. Mettre toutes les heures au nouveau format (`upgrade-hours`) — [agent, avec ton accord] (droit Docker requis)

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
- **Si interrompu** : l'ancien index reste intact ; relancer.
- C'est **le point de non-retour** (voir P6).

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

- **Pendant 20 à 40 s au démarrage de rust** : 503 `storage_busy` (ils
  réessaient).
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

### P6. Point de non-retour et retour arrière

**Point de non-retour : P3 (`drop-wallet-tables`).** Après, l'ancienne image
ne peut plus lire le magasin.

En pratique, le retour arrière simple n'est possible **qu'avant le début de
P2** : P2 redécoupe les heures et les fait pointer vers de nouveaux fichiers
de blocs, que l'ancien index ne connaît pas (il faudrait réimporter ces heures
depuis leurs archives).

**Retour arrière (avant P2)** — [toi] :

1. Coolify : arrêter `thp2-live` et `thp2-order`.
2. Remettre l'index :
   `sh_ 'cp /data/index-v0.sqlite /data/thp2/index.sqlite'`.
3. funrun : arrêter funrun, remettre sa base
   (`docker run --rm -v "$F":/data/funrun alpine cp /data/funrun/funrun-v2-backup.sqlite /data/funrun/funrun.sqlite`),
   puis remettre dans Coolify l'ancien `FUNRUN_SHA` et redéployer.
4. Remettre l'ancien `RUST_SHA` (et l'ancien compose rust, sans
   `thp2-order`), redéployer ; puis l'ancienne gateway et l'ancien dashboard
   si besoin (*Redeploy* d'une version précédente dans Coolify).

Les heures scellées par la nouvelle version ne sont pas dans la sauvegarde :
l'ancien collecteur les réimporte depuis les archives. Ce qui a été écrit dans
le stockage des comptes ou les webhooks depuis le merge est perdu avec
l'ancienne base funrun.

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
7. **Trades fantômes** : `sh_ 'ls /data/thp2/hours/*/order.t2 | wc -l'` ≈ le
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
   sert plus après P3 : `sh_ 'rm /data/index-v0.sqlite'` (≈ 16,5 Go rendus).
3. **Sauvegarde de la base funrun** : la garder une semaine, puis
   `rm /data/funrun/funrun-v2-backup.sqlite` dans le volume funrun.
4. **Ancienne ressource « functions » `msql5jwwbf9hxv9muzem1jvw`** [toi] :
   au moins **une semaine** après une mise en production sans souci, la
   supprimer dans Coolify **avec son volume**. Avant, vérifier que plus aucun
   client n'a besoin d'un programme SDK 0.1.

### Ap4. Passer à 60 jours (plus tard, séparément) — [agent, avec ton accord]

À ne faire qu'**après** la fin de P2 et P3.

1. Vérifier la place : ≈ 110 Go pour THP2 à 60 jours, plus le stockage des
   comptes.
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
- **Compteur d'usage de la gateway** : il écrit sur le disque (fsync) **à
  chaque requête**. Sous forte charge, cela peut ralentir la gateway. À
  surveiller ; correction prévue à part.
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
