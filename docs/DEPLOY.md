# Déploiement, mise à jour et reprise

Cette modification n’a pas été déployée. Le collecteur THP2 tourne déjà sur
Contabo hors Docker. Ce document décrit la bascule de token-api ; les capacités de
l'instance Coolify (compose multi-services, volumes nommés, `stop_grace_period`,
healthchecks, webhooks, proxy WebSocket) **doivent être vérifiées avant configuration**.

## Topologie

| VPS | Services | Exposition |
| --- | --- | --- |
| Contabo | compose **rust** (`thp2-live` + `thp2-order` + `thp2-derived` + `thp2-snapshots` + `thp2-repair` + `token-api`, conteneurs) et application **gateway** | seul `gateway` via le proxy HTTPS/WSS de Coolify |
| Hetzner | `dashboard` (Next) | HTTPS |
| Convex cloud | fonctions `dashboard/convex` | `*.convex.cloud` / `*.convex.site` |

Ne pas supposer qu'un réseau Docker Coolify relie les deux VPS : le dashboard ne
parle qu'à Convex ; Phoenix parle à Convex par HTTPS public (`CONVEX_SITE_URL`)
et, pour les clés, par le WebSocket de synchronisation Convex (`CONVEX_URL`).

### Synchronisation des clés et de l'usage

* **Clés** : si `GATEWAY_JWT_PRIVATE_KEY` est défini, Phoenix s'abonne à la
  requête `gateway:subscription` via le WebSocket Convex. Convex ne la relance
  que lorsqu'une clé, un compte ou l'usage change. À minuit UTC, Phoenix
  rouvre l'abonnement avec le nouveau jour ; aucun autre appel au repos,
  révocation immédiate. Phoenix s'authentifie avec un JWT RS256 qu'il signe
  lui-même ; Convex le vérifie avec `GATEWAY_JWKS`. Sans clé privée, Phoenix
  revient à la lecture HTTP toutes les 15 s (`/gateway/keys`).
* **Fail closed** : sans instantané valide ni ping serveur depuis 5 min, toutes
  les clés sont refusées.
* **Usage** : un envoi par heure (`usage_flush_interval_ms`), par lots de 100
  enchaînés. Les compteurs sont durables sur disque, par clé, pour
  l'affichage seulement : **aucun quota journalier**. Le dashboard affiche
  l'usage avec jusqu'à 1 h de retard.
* **Limite de débit** (`Gateway.RateLimit`) : **30 requêtes par seconde par
  compte** (toutes ses clés, révoquées comprises ; une clé sans compte a son
  propre compteur), rafale d'une seconde (seau de 30 jetons rempli à 30/s).
  Au-delà : `429 {"error":"rate_limited"}` avec `Retry-After` en secondes
  (arrondi au-dessus, au moins 1). Chaque requête compte 1, quelle que soit
  sa taille (export, stockage) ou son attente (`waitMs`). Compteur en
  mémoire, par nœud : un redémarrage de la gateway le remet à zéro (sans
  effet notable à cette échelle). La valeur est la même pour tous les comptes
  (constante du code, `RATE_LIMIT_PER_SECOND` dans `dashboard/convex/lib.ts`,
  vérifiée par un test de la gateway) ; seules les limites WebSocket (`ws`,
  `subs`) se règlent par compte dans l'admin. Convex garde dans les anciens
  documents `rpm`/`daily`, acceptés et ignorés ; l'instantané envoie encore
  `rpm: 1800, daily: 1000000000` pour qu'une ancienne gateway (retour
  arrière) accepte les clés.

Mise en place de la clé de signature (une fois) :

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out gateway_jwt.pem
cd gateway && mix gateway.jwks ../gateway_jwt.pem      # affiche le data URI JWKS
npx convex env set GATEWAY_JWKS '<data URI>'           # côté Convex, avant la gateway
# puis GATEWAY_JWT_PRIVATE_KEY=<contenu PEM> dans les variables de la gateway
```

Pour un déploiement de développement sans abonnement JWT, définir
`GATEWAY_JWKS` à la chaîne vide avec `npx convex env set GATEWAY_JWKS ''`.
Convex exige que cette variable existe lors du codegen, même si le fournisseur
JWT est optionnel. La valeur vide conserve le mode HTTP.

Le protocole de synchronisation est interne à Convex (version annoncée :
`convex_client_version`, alignée sur `dashboard/package.json`). S'il casse, les
clés sont refusées : retirer `GATEWAY_JWT_PRIVATE_KEY` rebascule en HTTP.

## Secrets (jamais dans le dépôt)

| Variable | Où | Rôle |
| --- | --- | --- |
| `INTERNAL_TOKEN` | token-api, gateway | API privée Rust |
| `SECRET_KEY_BASE`, `PHX_HOST` | gateway | Phoenix |
| `GATEWAY_SYNC_SECRET` | gateway **et** Convex (`npx convex env set`) | synchro clés/usage |
| `FUNRUN_ADMIN_SECRET` | gateway **et** Convex (`npx convex env set --prod`), même valeur | page admin « Fonctions » seulement (Convex → gateway `/internal/funrun/snapshot`), 32 octets au moins (`openssl rand -hex 32`), différent de `GATEWAY_SYNC_SECRET`. Absent : la page affiche « Convex n'est pas configuré » (ou 401 côté gateway) |
| `GATEWAY_URL` | Convex (`npx convex env set`) | URL publique de la gateway (`https://api.…`, sans `/` final) ; seule la page admin « Fonctions » s'en sert. Absente : la page affiche « Convex n'est pas configuré » |
| `CONVEX_SITE_URL` | gateway | `https://<deployment>.convex.site` |
| `GATEWAY_JWT_PRIVATE_KEY` | gateway | clé RSA PEM signant les JWT de la gateway (active l'abonnement aux clés) |
| `GATEWAY_JWKS` | Convex | clé publique correspondante (data URI, `mix gateway.jwks`) |
| `FUNCTIONS_WAIT_MAX_HELD` (16) / `FUNCTIONS_WAIT_MAX_HELD_PER_ACCOUNT` (4) | gateway (optionnel) | lectures d'exécution retenues (`waitMs`) en même temps, en tout (taille du pool dédié vers funrun) / par compte ; au-delà, la requête part sans attente, comme avant. À garder ≤ `FUNRUN_WAIT_MAX_HELD` (la place que funrun réserve à ce pool) |
| `WEBHOOK_BLOCKED_CIDRS` | gateway (recommandé) | nos propres adresses publiques (IP de Contabo, proxy Coolify), en plus des plages privées : `1.2.3.4, 2a02:…/64`. Une valeur invalide empêche la gateway de démarrer. `WEBHOOK_RATE_PER_SEC` (20) et `WEBHOOK_HOST_RATE_PER_SEC` (50) règlent les débits par compte et par hôte de destination |
| `CONVEX_URL` | gateway (optionnel) | `https://<deployment>.convex.cloud` ; déduit de `CONVEX_SITE_URL` par défaut |
| `API_KEY_ENCRYPTION_KEY` | Convex (`npx convex env set --prod`) | secret de 32 octets en base64 (`openssl rand -base64 32`) qui chiffre la copie des clés API (AES-256-GCM) pour le bouton « Copier ». Absente ou invalide : la création marche, sans copie, et le dashboard l'indique. À garder : la changer rend les copies existantes illisibles (il faut alors régénérer les clés) ; jamais dans le dépôt |
| `ADMIN_EMAILS` | Convex | amorçage des administrateurs (e-mails Google vérifiés) |
| `AUTH_PRIVATE_KEY`, `AUTH_JWKS` | Convex | Convex Auth v2 (`npx @convex-dev/auth@beta` les génère et les pose) |
| `AUTH_GOOGLE_CLIENT_ID`, `AUTH_GOOGLE_CLIENT_SECRET` | Convex | client OAuth Google ; redirection `<CONVEX_SITE_URL>/oauth/google/callback` |
| `DASHBOARD_ORIGINS` | Convex | origines du dashboard autorisées en retour OAuth |
| `CONVEX_DEV_DEPLOY_KEY` | secret GitHub du dépôt | codegen Convex (composants) en CI |
| `NEXT_PUBLIC_CONVEX_URL` | build Next (non secret) | client Convex |

## Configuration Coolify v4.6.0 (images de la CI)

Une seule instance Coolify ; Contabo et Hetzner y sont ajoutés comme serveurs
(SSH). Aucun réseau entre les deux VPS n'est nécessaire. Coolify ne construit
rien : il tire les images `ghcr.io/<owner-en-minuscules>/token-history-<service>:<sha>`
publiées par la CI, uniquement pour les services modifiés.

1. **Registre** : si les paquets GHCR sont privés, sur chaque serveur
   `docker login ghcr.io` avec un jeton GitHub `read:packages` (ou rendre les
   paquets publics).
2. **Contabo, service « rust »** : ressource *Docker Compose (raw)* avec le contenu
   de `deploy/rust.compose.yml`, variables `GHCR_OWNER` (propriétaire GitHub en
   minuscules, par exemple `johannc-dev`), `INTERNAL_TOKEN` et `RUST_SHA` initial. Activer
   *Connect to predefined network*. Pas de domaine. Auto-deploy Git désactivé.
   Le compose lui-même n'est pas mis à jour par la CI : le recopier à la main
   s'il change.
3. **Contabo, application « gateway »** : ressource *Docker Image*
   `ghcr.io/<owner-en-minuscules>/token-history-gateway`, port 4000, domaine `https://api.…`,
   *Connect to predefined network* activé, variables de `deploy/contabo.env.example`.
   `RUST_API_URL=http://<conteneur token-api>:8787` : relever le nom réel du
   conteneur (`docker ps` sur Contabo, de la forme `token-api-<uuid du service>`)
   et vérifier `docker exec <gateway> wget -qO- http://<nom>:8787/health/live`.
   Ajouter un stockage persistant nommé `gateway-usage`, monté sur `/data`,
   accessible à l'utilisateur du conteneur (UID 10002). Le fichier
   `USAGE_STORE_PATH=/data/usage.dets` conserve les compteurs et l'identité du
   gateway après remplacement du conteneur. La déclaration `VOLUME` de l'image
   seule ne garantit pas que Coolify réutilise ce stockage au redéploiement.
   Garder une seule instance du gateway sur ce stockage.
4. **Hetzner, application « dashboard »** : *Docker Image*
   `ghcr.io/<owner-en-minuscules>/token-history-dashboard`, port 3000, domaine du site.
   `NEXT_PUBLIC_CONVEX_URL` est intégré à l'image au build CI (variable GitHub).
5. **GitHub** (environnement `production`) :
   - variables : `DEPLOY_ENABLED=true`, `COOLIFY_URL`, `COOLIFY_RUST_UUID`,
     `COOLIFY_GATEWAY_UUID`, `COOLIFY_DASHBOARD_UUID`, `NEXT_PUBLIC_CONVEX_URL`,
     `NEXT_PUBLIC_API_BASE_URL` ;
   - secret : `COOLIFY_TOKEN` (jeton API Coolify, permissions read + write + deploy).
     Le mettre dans l'environnement `production` (pas au niveau du dépôt), et
     limiter cet environnement à la branche `main` (*Deployment branches*).
   - vérification du compose Rust : secret d'environnement `COOLIFY_SERVICE_VERIFY_KEY`,
     variables `COOLIFY_SERVICE_SSH_TARGET` (`zyrk@5.189.173.137`) et
     `COOLIFY_SERVICE_SSH_KNOWN_HOSTS` (clé d'hôte vérifiée). Installer
     `scripts/coolify-service-status.sh` sur Contabo sous
     `/usr/local/bin/zyrk-deploy-status`, propriétaire root, mode 755. Autoriser
     la clé publique dédiée dans `~zyrk/.ssh/authorized_keys` avec le préfixe
     `restrict,command="/usr/local/bin/zyrk-deploy-status"`. Cette clé ne peut
     exécuter que la lecture des versions et états des quatre conteneurs Rust
     (`thp2-live`, `thp2-order`, `thp2-derived`, `thp2-snapshots`, `token-api`).
     Elle ne permet ni shell, ni tunnel, ni lecture des variables d'environnement.
   - Au niveau du dépôt, définir le secret `CONVEX_DEV_DEPLOY_KEY` : le job
     dashboard ne dépend pas de l'environnement `production`.

À chaque push sur `main` : tests des services modifiés → images `:<sha>` →
`scripts/coolify-deploy.sh` met le tag (`docker_registry_image_tag` pour une
application, variable `RUST_SHA` pour le service) puis appelle `/api/v1/deploy`
dans l'ordre funrun → Rust → gateway → dashboard. Pour les applications, le script attend
`finished` via `/deployments/{uuid}`. Pour un service Compose, Coolify ne renvoie
pas de `deployment_uuid` : le script vérifie directement sur le serveur que les
deux conteneurs ont été recréés avec le SHA attendu, que l'API est saine et que
le collecteur tourne. Le collecteur n'a pas de healthcheck Docker : Coolify peut
donc indiquer `running:unknown` même après un déploiement réussi. La confirmation
repose sur les conteneurs inspectés directement. Les anciens conteneurs, même sains, ne valident
pas le déploiement. Après 120 vérifications espacées de 5 secondes, le script
échoue et les étapes suivantes restent bloquées. Consulter alors les logs de
démarrage du service dans Coolify. Le job affiche régulièrement les versions et
états observés pendant l'attente.

Une modification du seul site ne touche ni Rust ni Phoenix. Une modification des
scripts de déploiement reconstruit les images pour disposer du SHA à déployer.
`python3 scripts/test-coolify-deploy.py` vérifie les réponses HTTP applicatives et
Compose, les refus, les délais dépassés et le maintien des anciens conteneurs.
La clé de vérification doit être configurée avant un déploiement Rust ; le script
le contrôle avant toute modification Coolify. Pour un appel local, fournir
`COOLIFY_SERVICE_SSH_TARGET`, `COOLIFY_SERVICE_SSH_KEY_FILE` et
`COOLIFY_SERVICE_SSH_KNOWN_HOSTS_FILE`.

**Rollback d'image** : relancer le script avec l'ancien SHA
(`COOLIFY_URL=… COOLIFY_TOKEN=… scripts/coolify-deploy.sh application <uuid> <ancien-sha>`).

## Sécurité de la CI (runner auto-hébergé)

Le runner `nathan-linux` (machine de développement, utilisateur `johann`)
exécute les tests **et** construit les images de production puis lance le
déploiement (`COOLIFY_TOKEN`, clé SSH de vérification). Du code qui tourne sur
ce runner peut lire tout ce que cet utilisateur lit et, avec l'accès Docker,
devenir root sur la machine. Ce que fait `.github/workflows/ci.yml` :

- **Pas de code de fork** : le job `changes`, dont tous les autres dépendent,
  ne tourne pas pour une PR dont la branche vient d'un autre dépôt
  (`github.event.pull_request.head.repo.full_name == github.repository`).
- **Caches séparés** : `~/.cache/zyrk-ci/main/…` pour `main`,
  `~/.cache/zyrk-ci/pr/…` pour les PR (cargo `target`, mix, npm, bun). Les
  anciens dossiers `~/.cache/zyrk-ci/cargo-target` et `~/.cache/zyrk-ci/gateway`
  ne servent plus : les supprimer à la main quand aucun job ne tourne.
- **Images et déploiement** : seulement sur un push vers `main`. Le builder
  BuildKit `zyrk-ci-v1` ne sert qu'au job `images` (jamais aux PR) ;
  `vars.RELEASE_NO_CACHE=true` reconstruit sans aucune couche en cache.
- **Runners** : `vars.CI_RUNNER_LABELS` (tests) et `vars.RELEASE_RUNNER_LABELS`
  (`images`, `deploy`) choisissent les runners, en JSON, par exemple
  `["self-hosted","linux","x64","zyrk-release"]`. Vides : tout reste sur le
  runner actuel.
- **Durée bornée** : le job `rust` a `timeout-minutes: 30` (un test bloqué
  ne garde pas le runner).
- **Droits** : `permissions: {}` au niveau du workflow, `contents: read` par
  job, `packages: write` pour `images` seulement. Le seul secret d'un job de
  test est `CONVEX_DEV_DEPLOY_KEY` (déploiement Convex **de dev**, nécessaire
  au codegen des composants) ; les secrets de production ne vont qu'au job
  `deploy`.
- **Épinglage** : actions tierces par SHA de commit (version en commentaire),
  images de base des Dockerfile par `@sha256:`. Pour monter de version :
  `gh api repos/<action>/commits/<tag> --jq .sha` et
  `docker buildx imagetools inspect <image>:<tag>`.

Ces protections ne remplacent pas une séparation réelle : tant que tests et
images partagent la même machine et le même utilisateur Docker, une PR
(même d'un collaborateur) peut atteindre les caches et le builder de `main`.
Réglages à faire hors du dépôt : voir le rapport de la PR #42 et
`docs/RELEASE_GUIDE.md`, A0.

## Fonctions hébergées : funrun v2 (bascule)

funrun (`crates/funrun` + `crates/funrun-sandbox`) remplace l'ancien runtime
des fonctions. C'est une ressource Coolify **séparée**, sur Contabo, à côté de
la ressource « rust » dont elle lit le volume THP2 en lecture seule. Elle n'a
pas de port public : seule la gateway l'appelle. L'image
`ghcr.io/<owner>/token-history-funrun:<sha>` est construite par la CI au push
sur `main`. Si la variable GitHub `COOLIFY_FUNRUN_UUID` est vide, un push qui
touche funrun **ne déploie rien** (le job `deploy` échoue avant toute étape,
pour ne jamais déployer rust sans funrun).

### À faire dans Coolify et GitHub **avant le merge**, dans cet ordre

1. **Vérifier l'hôte Contabo** (lecture seule) :
   - `docker version --format '{{.Server.Version}}'` : **28 ou plus**, sinon
     retirer la ligne `writable-cgroups=true` du compose (funrun retombe sur la
     surveillance de la mémoire résidente, journal `memory_cap mode=rss_watchdog`) ;
   - `sysctl kernel.apparmor_restrict_unprivileged_userns` : `1` sur Ubuntu
     récent (Contabo, Ubuntu 26.04). Le compose utilise donc le profil
     AppArmor `funrun` (étape 1 bis) ;
   - `sysctl user.max_user_namespaces` : doit être supérieur à 0 ;
   - `docker volume ls | grep thp2-data` : noter le **nom exact** du volume THP2
     de la ressource « rust » (Coolify le préfixe, par exemple
     `<uuid>_thp2-data`) ;
   - `docker ps --format '{{.Names}}' | grep -E 'token-api|gateway'` : noter le
     nom des conteneurs `token-api-<uuid>` et de la gateway ;
   - dans Coolify, **noter la valeur actuelle de `FUNCTIONS_URL`** de la
     gateway (adresse de l'ancien runtime) : c'est elle que le retour arrière
     remet en place (étape 9).
1 bis. **Charger le profil AppArmor `funrun`** sur Contabo. C'est le profil
   `docker-default` de Docker plus la seule permission `userns`, dont chaque
   sandbox a besoin pour son namespace réseau vide (le seccomp du sandbox
   interdit ensuite `unshare` au code invité). Sans ce profil chargé, Docker
   refuse de démarrer le conteneur. Depuis le dépôt :

   ```bash
   scp -i ~/.ssh/contabo-vps deploy/apparmor/funrun zyrk@5.189.173.137:/tmp/funrun.apparmor
   ssh -i ~/.ssh/contabo-vps zyrk@5.189.173.137
   sudo install -o root -g root -m 644 /tmp/funrun.apparmor /etc/apparmor.d/funrun
   sudo apparmor_parser -r -W /etc/apparmor.d/funrun
   sudo aa-status | grep -w funrun   # doit afficher « funrun »
   ```

   Le fichier dans `/etc/apparmor.d` est rechargé à chaque redémarrage du
   serveur. À refaire (même commandes) si `deploy/apparmor/funrun` change.
   Retrait : `sudo apparmor_parser -R /etc/apparmor.d/funrun` puis supprimer
   le fichier.
2. **Créer la ressource** : *+ New → Docker Compose (raw)* sur le serveur
   Contabo, nom `funrun`, contenu de `deploy/funrun.compose.yml` (recopié à la
   main à chaque changement, comme pour « rust »). *Connect to predefined
   network* activé. Pas de domaine. Auto-deploy Git désactivé. **Ne pas la
   démarrer** : l'image n'existe pas encore. Noter son **UUID** (dans l'URL de
   la ressource) : le conteneur s'appellera `funrun-<uuid>`.
3. **Variables de la ressource** :

   | Variable | Valeur |
   | --- | --- |
   | `FUNRUN_SHA` | `0` pour l'instant ; la CI le remplace à chaque déploiement |
   | `FUNCTIONS_TOKEN` | **la même valeur** que `FUNCTIONS_TOKEN` de la gateway (32 octets au moins) |
   | `INTERNAL_TOKEN` | **la même valeur** que `INTERNAL_TOKEN` de la ressource « rust » |

   Les noms du conteneur token-api, de la gateway, du volume THP2 et du
   réseau sont écrits en dur dans `deploy/funrun.compose.yml` pour Contabo ;
   s'ils changent (ressource recréée), corriger le fichier.

   **Réglages modifiables à chaud** (facultatifs, valeur par défaut entre
   parenthèses) : les ajouter dans les variables de la ressource puis
   *Redeploy*. funrun redémarre ; les jobs en file sont gardés, ceux en cours
   sont relancés.

   | Variable | Rôle |
   | --- | --- |
   | `FUNRUN_MAX_SANDBOXES` (4) | comptes actifs en même temps (un processus chacun) |
   | `FUNRUN_MAX_RUNNING` (16) | exécutions en même temps, tous comptes confondus |
   | `FUNRUN_SANDBOX_RSS_BYTES` (2147483648) | mémoire max d'un processus de compte |
   | `FUNRUN_SANDBOX_RECYCLE_PERCENT` (50) | au-dessus de ce pourcentage de `FUNRUN_SANDBOX_RSS_BYTES`, un moteur JavaScript qui retient plus de 32 MiB après une exécution (ou qui en a fait 20 au-dessus du seuil) est remplacé par un neuf, prêt avant l'exécution suivante (hors du temps des exécutions) ; en dessous, rien ne change ; 0 : jamais |
   | `FUNRUN_SANDBOX_TRIM_PERCENT` (75) | au-dessus de ce pourcentage de `FUNRUN_SANDBOX_RSS_BYTES`, un moteur JavaScript qui vient de finir une exécution rend sa mémoire au système (hors du temps de l'exécution) ; 0 : jamais |
   | `FUNRUN_SANDBOX_SHED_PERCENT` (95) | au-dessus de ce pourcentage, le processus arrête l'exécution qui tient le plus de mémoire (`account_memory_limit`, réessayée une fois) au lieu d'être tué en entier, une à la fois et seulement si l'arrêt précédent a vraiment rendu de la mémoire ; 5 points plus bas, il fait d'abord le ménage dans tous ses moteurs ; 0 : jamais (le processus est alors tué en entier au-delà de la limite, comme avant) |
   | `FUNRUN_SANDBOX_IDLE_MS` (300000) | arrêt d'un processus de compte inactif |
   | `FUNRUN_SANDBOX_HOLD_MS` (120000) | un processus occupé sans pause depuis ce temps est vidé pour un autre compte qui attend une place : il ne démarre plus de nouvelle exécution de son compte, celles en cours finissent (rien n'est arrêté ni relancé), puis la place passe au compte qui attend (incident `sandbox_draining`) ; 0 : jamais |
   | `FUNRUN_ACCOUNT_OPS_PER_SEC` (2000) | opérations `ctx` par seconde d'un compte qui touchent la base ou le disque (état, emit, jobs, stockage) ; au-delà, elles attendent |
   | `FUNRUN_WAIT_MAX_HELD` (16) / `FUNRUN_WAIT_MAX_HELD_PER_ACCOUNT` (4) | lectures d'exécution retenues (`waitMs`) en même temps, en tout / par compte ; au-delà, réponse immédiate comme avant (FUNCTIONS.md, « Attente longue ») ; `FUNRUN_WAIT_MAX_HELD` vaut au plus 4096 (au-delà, funrun refuse de démarrer). funrun accepte 64 connexions + `FUNRUN_WAIT_MAX_HELD` (80 par défaut) : les autres appels gardent leurs 64. Une lecture retenue ne prend aucun thread (`pids_limit` inchangé) ; le compose fixe `nofile` à 65536 |
   | `FUNRUN_ACCOUNT_PARALLEL` (8) | exécutions en même temps pour un compte (2 à 64) |
   | `FUNRUN_ACCOUNT_QUEUED` (1000) | exécutions en file pour un compte |
   | `FUNRUN_MAX_PROGRAMS` (32) | programmes déployés par compte, pour tout le service ; au-delà, un déploiement de nouveau nom répond `429 program_count_limit` (un `DELETE /v1/functions/programs/{nom}` libère une place). Le baisser ne supprime rien : les comptes au-dessus gardent leurs programmes et ne peuvent plus en ajouter |
   | `FUNRUN_WORKFLOW_CPU_MS` (60000) | CPU total d'un workflow, enfants compris |
   | `FUNRUN_WORKFLOW_READ_MS` (180000) | temps de lecture d'historique d'un workflow (CPU passé à servir les lectures), enfants compris |
   | `FUNRUN_WORKFLOW_READ_MB` (1024) | volume d'historique lu par un workflow, enfants compris |
   | `FUNRUN_EXEC_CPU_MS` (10000) | CPU d'une exécution, lectures d'historique non comprises |
   | `FUNRUN_EXEC_READ_MS` (30000) | temps de lecture d'historique d'une exécution |
   | `FUNRUN_EXEC_WALL_MS` (60000) | durée d'une exécution (≥ CPU), attente des lectures d'historique non comprise (jusqu'à `FUNRUN_EXEC_READ_WAIT_MS`) |
   | `FUNRUN_READ_LIMIT_MODE` (`strict`) | `strict` : limites de lecture ci-dessus (256 Mio et 30 s par exécution, 1 Gio et 180 s par workflow). `meter` : les lectures sont seulement mesurées (`readBytes`, `readMs`), sous les plafonds de sécurité `FUNRUN_METER_*` ; jamais plus strict que `strict`. Mesures et choix : [READ_BUDGETS.md](READ_BUDGETS.md) |
   | `FUNRUN_METER_EXEC_READ_MB` (16384), `FUNRUN_METER_EXEC_READ_MS` (300000) | en `meter` : historique lu et temps de lecture (CPU) d'une exécution, au plus |
   | `FUNRUN_METER_WORKFLOW_READ_MB` (65536), `FUNRUN_METER_WORKFLOW_READ_MS` (1800000) | en `meter` : les mêmes pour un workflow, enfants compris |
   | `FUNRUN_EXEC_READ_WAIT_MS` (840000) | attente des lectures d'historique rendue à la durée d'une exécution, au plus : une exécution dure au plus `FUNRUN_EXEC_WALL_MS` + cette valeur (15 min par défaut). 0 : les lectures comptent dans la durée, comme avant |
   | `FUNRUN_EXEC_READ_CALL_WAIT_MS` (120000) | attente rendue pour un seul appel de lecture, au plus : une lecture bloquée finit par compter dans la durée |
   | `FUNRUN_EXEC_HEAP_MB` (256) | mémoire JavaScript d'une exécution |
   | `FUNRUN_EXEC_STORAGE_MB` (1024) | stockage utilisateur lu + écrit par une exécution |
   | `FUNRUN_STORAGE_DIR` (`/data/funrun/storage`) | stockage utilisateur (`ctx.storage`) ; vide : désactivé |
   | `FUNRUN_STORAGE_SHORT_QUOTA_MB` (1024), `FUNRUN_STORAGE_SHORT_TTL_HOURS` (24) | espace `short` d'un compte et durée de vie après la dernière écriture |
   | `FUNRUN_STORAGE_LONG_QUOTA_MB` (500), `FUNRUN_STORAGE_LONG_TTL_HOURS` (168) | espace `long` |
   | `FUNRUN_STORAGE_DURABLE_MB` (50) | espace `durable` d'un compte (n'expire jamais) |
   | `FUNRUN_STORAGE_MAX_OBJECTS` (100000) | objets par espace et par compte (borne l'index et les inodes) |
   | `FUNRUN_STORAGE_MIN_OBJECT_BYTES` (4096) | quota minimal compté par objet, plus sa clé et ses métadonnées |
   | `FUNRUN_STORAGE_MAX_OBJECT_MB` (64) | plus gros objet stocké |
   | `FUNRUN_STORAGE_DISK_CAP_GB` (50), `FUNRUN_STORAGE_MIN_FREE_GB` (10) | plafond de tout le stockage utilisateur, et place libre minimale du volume : au-delà, les écritures échouent (`storage_full`) ; au-delà de 90 % du plafond, journal `storage_near_cap` et `nearCap` dans le snapshot admin |
   | `FUNRUN_STORAGE_DURABLE_RESERVE_GB` (5) | part du plafond gardée pour `durable` : `short` et `long` s'arrêtent avant, `durable` reste écrivable |
   | `FUNRUN_STORAGE_ACCOUNT_IO_MBPS` (64) | débit de lecture + écriture du stockage d'un compte (fonctions et HTTP) ; au-delà, les opérations attendent (5 s au plus, puis `storage_rate_limited`) |
   | `FUNRUN_STORAGE_HTTP_PER_ACCOUNT` (4), `FUNRUN_STORAGE_HTTP_GLOBAL` (32) | requêtes HTTP de stockage en même temps, par compte et en tout (< 64 connexions) ; au-delà, 429 `storage_busy` |
   | `FUNRUN_STORAGE_HTTP_MIN_KBPS` (64) | débit minimal d'un envoi ou d'un téléchargement HTTP après 10 s : plus lent, il est coupé |
   | `FUNRUN_REPLAY_MAX_DURATION_MS` (1800000) | durée réelle maximale d'un replay, attentes comprises |
   | `FUNRUN_REPLAY_FEED_MB` (16), `FUNRUN_REPLAY_FEED_ACCOUNT_MB` (32), `FUNRUN_REPLAY_FEED_WAIT_MS` (120000) | emits et résultats d'un replay en attente de lecture, par replay et par compte ; sans lecture pendant ce délai, le replay échoue (`replay_feed_full`) |
   | `FUNRUN_MEM_LIMIT` (9g), `FUNRUN_CPUS` (4) | mémoire et cœurs du conteneur |
   | `FUNRUN_EXEC_COMPUTE_MS` (300000) | temps service `ctx.compute` d'une exécution (tous les fils) |
   | `FUNRUN_COMPUTE_DAILY_S` (0 : pas de plafond) | temps service `ctx.compute` d'un compte par jour UTC (passé par `deploy/funrun.compose.yml`) ; une exécution en réserve sa part (au plus `FUNRUN_EXEC_COMPUTE_MS`) à son premier appel de `ctx.compute`, jusqu'à sa fin |
   | `FUNRUN_EXPORT_COMPUTE_GLOBAL` (1) | `POST /v1/compute` (exports `zyrk export --compute`) en cours à la fois dans l'orchestrateur ; chacun peut tenir ≈ 768 MiB estimés et 2 fils |

   **Règle mémoire** : garder `FUNRUN_MEM_LIMIT` ≥ `FUNRUN_MAX_SANDBOXES` ×
   `FUNRUN_SANDBOX_RSS_BYTES` + les tmpfs (0,5 Gio d'index du direct + 16 Mio
   de `/tmp`, comptés dans la mémoire du conteneur) + 256 Mio pour
   l'orchestrateur. Par défaut : 4 × 2 Gio + 0,53 Gio + 0,25 Gio ≤ 9 Go (le serveur a
   23 Go). Pour 2 comptes seulement : `FUNRUN_MAX_SANDBOXES=2` et
   `FUNRUN_MEM_LIMIT=6g`. Hors de cette règle : un `POST /v1/compute` en
   cours (`FUNRUN_EXPORT_COMPUTE_GLOBAL`, 1 par défaut) peut tenir jusqu'à
   ≈ 0,9 Gio de plus dans l'orchestrateur ; si toutes les sandboxes sont à
   leur plafond en même temps, le noyau tue une sandbox d'abord (voir plus
   bas). Pour l'y faire entrer, passer `FUNRUN_MEM_LIMIT` à `10g` (le
   serveur a 23 Go). funrun vérifie
   cette règle au démarrage (il lit `memory.max` de son cgroup) et **refuse de
   démarrer** si elle est fausse (journal `fatal` avec la valeur à changer).
   Le compose pose `oom_score_adj: -900` sur le conteneur et chaque sandbox
   remonte le sien à 1000 : si la mémoire manque quand même, le noyau tue une
   sandbox, jamais l'orchestrateur. `python3 scripts/test-deployment.py`
   vérifie la même règle pour les valeurs par défaut.

   Le volume de données `funrun-data` (base SQLite `/data/funrun/funrun.sqlite`)
   est créé par le compose ; rien à préparer. `FUNRUN_VERSION` (affichée sur
   la page admin) est posée par le compose à partir de `FUNRUN_SHA` : rien à
   régler. **Jamais**
   `FUNRUN_ALLOW_WEAK_ISOLATION=1` en production.

   Réglages internes, **à laisser vides en production** : `FUNRUN_SANDBOX_UID_BASE`
   et `FUNRUN_SANDBOX_UID_COUNT` (plage d'utilisateurs des sandboxes ; le
   nombre doit dépasser 2 × `FUNRUN_MAX_SANDBOXES`), `FUNRUN_CGROUP_ROOT`
   (`off` retire la limite mémoire par sandbox), `FUNRUN_SANDBOX_LOG`
   (journaux de débogage des sandboxes, relayé tel quel).

   Repli de lecture de l'historique : `HISTORY_COLUMNS_DECODER` (relayée aux
   sandboxes) choisit le décodeur des heures scellées. `tree`, `old` ou `off`
   (majuscules ou minuscules, espaces ignorés) : l'ancien décodeur
   (`packed2::project`, puis une ligne `Row` par ligne). `flat`, `new`, `on`,
   vide ou absente : le décodeur par colonnes (`history-columns/src/flat.rs`,
   par défaut). **Toute autre valeur** (faute de frappe) : l'ancien décodeur,
   avec un avertissement dans le journal de funrun au démarrage
   (`"event":"warning"`, message `HISTORY_COLUMNS_DECODER=... reading sealed
   history with the OLD decoder`) et sur la sortie d'erreur de chaque
   sandbox ; on ne reste donc jamais par erreur sur le nouveau décodeur en
   voulant le couper. Résultats identiques au bit près, environ 4 fois plus
   lent ; un redémarrage du service suffit, sans redéploiement. À laisser
   vide sauf soupçon d'écart.

   Interrupteurs du chemin de lecture (`docs/READ_PATH.md`) : funrun vide
   l'environnement de chaque sandbox et ne lui passe que la liste
   `funrun::sandbox::FORWARDED_ENV` : `RUST_BACKTRACE`, `FUNRUN_SANDBOX_LOG`,
   `HISTORY_COLUMNS_DECODER`, `FUNRUN_BATCH_READS`, `FUNRUN_ADAPTIVE_SAFE`,
   `FUNRUN_SANDBOX_TRIM_PERCENT`, `FUNRUN_SANDBOX_SHED_PERCENT`,
   `FUNRUN_SANDBOX_RECYCLE_PERCENT` et les neuf
   `TOKEN_HISTORY_*` (`READ_QUEUE`, `READ_DEPTH`, `WINDOW_PLAN`,
   `INDEX_PREFETCH`, `READ_AHEAD`, `READ_AHEAD_HOURS`, `READ_AHEAD_MB`,
   `READ_AHEAD_INFLIGHT_KB`, `READ_AHEAD_ASSUMED_MBPS`). Les poser sur le
   service funrun suffit ; au démarrage, funrun écrit l'état reçu par les
   sandboxes (`"event":"sandbox_read_switches"`, `batch_reads` `on`/`off`,
   et les interrupteurs posés). `FUNRUN_BATCH_READS` reste **vide** en
   production tant que la mesure sur le disque de production n'est pas
   faite ; le lanceur local du SDK suit la même variable de son propre
   processus : la poser de la même façon des deux côtés.

   `FUNRUN_ADAPTIVE_SAFE` (par défaut `1`, posée dans le compose) : chaque
   fonction d'un programme apprend si le mode « efficacité » de V8 la rend
   plus rapide et l'utilise alors (`crates/funrun-sandbox/README.md`,
   « Adaptive Safe mode »). `0` : coupé, chaque exécution exactement comme
   avant ; un redémarrage du service suffit.

   **Stockage utilisateur** (`ctx.storage`) : même volume, dossier
   `/data/funrun/storage` (créé au démarrage, mode 0700, lisible par
   l'orchestrateur seul ; les sandboxes n'y ont jamais accès). Il contient un
   index SQLite (`index.sqlite`) et un fichier par objet. Accessible aussi par
   HTTP via la passerelle (`/v1/functions/storage/*`, envois de 64 MiB au plus,
   relayés par morceaux de 1 Mo sans tout garder en mémoire). Capacité :
   au pire 1,55 GiB par compte actif (1 GiB `short` + 500 MiB `long` + 50 MiB
   `durable`), soit **155 GiB pour 100 comptes pleins**, dont 5 GiB qui ne
   partent jamais d'eux-mêmes (`durable`, à sauvegarder avec le volume) ; en pratique `short` se vide 24 h
   après la dernière écriture. Le plafond `FUNRUN_STORAGE_DISK_CAP_GB`
   (50 GiB par défaut, dont 5 GiB réservés à `durable` ; le disque entier du
   serveur fait 200 Go, THP2 compris) et la place libre minimale
   (`FUNRUN_STORAGE_MIN_FREE_GB`, 10 GiB) protègent le disque de l'hôte (qui
   porte aussi THP2) : régler le plafond sur la place réellement libre. Pour un
   volume dédié, monter un autre volume sur `/data/funrun/storage` (ou changer
   `FUNRUN_STORAGE_DIR`). Suivi : `du -sh` du dossier sur l'hôte ; les
   expirations sont supprimées toutes les 30 s.
4. **Clé de vérification de la CI** (la même que pour « rust ») :
   réinstaller la nouvelle version de `scripts/coolify-service-status.sh` sous
   `/usr/local/bin/zyrk-deploy-status` (root, mode 755), puis changer la ligne
   de la clé dans `~zyrk/.ssh/authorized_keys` en
   `restrict,command="/usr/local/bin/zyrk-deploy-status <uuid funrun>" ssh-ed25519 …`.
   La vérification de « rust » marche toujours avec cette ligne.
   **Faire cette étape avant l'étape 5, jamais l'inverse** : si
   `COOLIFY_FUNRUN_UUID` existe alors que la clé n'autorise pas encore l'UUID
   funrun, la vérification refuse (code 2) et le premier déploiement qui touche
   funrun échoue, sans rien casser.
5. **GitHub** (environnement `production`) : ajouter la variable
   `COOLIFY_FUNRUN_UUID` = UUID de l'étape 2. À partir de là, chaque push sur
   `main` qui touche funrun construit l'image, met `FUNRUN_SHA` et attend un
   conteneur `funrun-<uuid>` sain avec le bon SHA.
6. **Merger la PR.** La CI construit et déploie funrun **en premier**, puis
   rust, la gateway et le dashboard. Au démarrage, funrun lance `funrun-sandbox --probe` avec un vrai
   utilisateur de sandbox ; **si l'isolation est incomplète, le service
   s'arrête** (journal `fatal`, conteneur jamais sain, déploiement CI en
   échec). Dans les journaux d'un démarrage réussi : `sandbox_users`,
   `memory_cap mode=cgroup`, `sandbox_probe` puis `listening 0.0.0.0:8790`.
   Les étapes de déploiement s'enchaînent : **si funrun échoue, rust, la
   gateway et le dashboard ne sont pas déployés**. Dans ce cas, corriger puis
   relancer le job `deploy` (*Re-run failed jobs*), et ne passer à l'étape 7
   qu'avec un conteneur funrun sain.

### Sécurité du conteneur funrun : root et `seccomp=unconfined`

**Ce qui est en place.** L'orchestrateur tourne en uid 0 *dans* le conteneur,
mais sans les pouvoirs de root : `cap_drop: ALL` puis seulement `SETUID`,
`SETGID` (lancer chaque sandbox sous l'uid de son compte) et `KILL` (arrêter
un sandbox bloqué), `no-new-privileges`, système de fichiers en lecture seule,
profil AppArmor `funrun` (celui de Docker + `userns`), cgroup privé,
`pids_limit`, mémoire et CPU plafonnés. Le code des clients ne tourne jamais
dans l'orchestrateur : chaque sandbox prend un uid sans capacité, un
namespace réseau vide, Landlock (lecture seule sur THP2) et **son propre
filtre seccomp, bien plus strict que celui de Docker**, avant la première
ligne de code client (`crates/funrun-sandbox/README.md`).

**Pourquoi `seccomp=unconfined`.** Le profil seccomp par défaut de Docker
refuse `unshare(CLONE_NEWUSER | CLONE_NEWNET)` aux processus sans
`CAP_SYS_ADMIN` ; or chaque sandbox en a besoin pour son namespace réseau
vide. Donner `CAP_SYS_ADMIN` serait bien pire. Pourquoi root : Docker ne donne
aucune capacité à un `USER` non root (pas d'ensemble *ambient*) et
`no-new-privileges` interdit les capacités de fichier ; un orchestrateur non
root ne pourrait donc pas changer d'uid pour lancer les sandboxes.

**Le compromis (risque restant).**

- L'orchestrateur, `funrun-live-index` et chaque sandbox *avant* son propre
  filtre n'ont **aucun filtre seccomp** : tous les appels système du noyau
  leur sont ouverts (mais sans capacité, sous AppArmor). Une faille du noyau
  atteignable sans privilège serait exploitable depuis l'orchestrateur s'il
  était compromis. Le code client, lui, reste toujours derrière le filtre du
  sandbox.
- Un orchestrateur compromis (il n'écoute que la gateway, sur le réseau
  interne, avec `FUNCTIONS_TOKEN`) est uid 0 avec `SETUID` : il peut lire la
  base `funrun.sqlite` et le stockage de **tous** les comptes, et prendre
  l'uid de n'importe quel sandbox. Il ne peut ni monter, ni charger de module,
  ni sortir du conteneur sans une faille du noyau.

**Proposition : un profil seccomp sur mesure (pas encore appliqué).** Partir
du profil par défaut de Docker *de la version du démon de Contabo* et y
ajouter seulement `unshare` (et `clone`/`clone3` avec `CLONE_NEWUSER` et
`CLONE_NEWNET`) sans condition de capacité. Tout le reste du profil Docker
reste bloqué pour l'orchestrateur. Étapes, sur une machine de test d'abord :

1. Récupérer le profil de la version du démon (`docker version`) :
   `https://raw.githubusercontent.com/moby/profiles/<version>/seccomp/default.json`
   (ou `moby/moby`, `profiles/seccomp/default.json`, au tag de la version).
2. Dans `syscalls`, ajouter une entrée
   `{"names": ["unshare", "setns"], "action": "SCMP_ACT_ALLOW"}` et retirer
   `unshare` des entrées conditionnées par `CAP_SYS_ADMIN` ; pour `clone`,
   enlever le masque qui refuse `CLONE_NEWUSER|CLONE_NEWNET` (`clone3` est
   déjà renvoyé en `ENOSYS` par Docker, la glibc retombe sur `clone`).
3. L'enregistrer dans le dépôt (`deploy/seccomp/funrun.json`), le copier sur
   l'hôte (`/etc/docker/seccomp/funrun.json`, root, 644) et remplacer
   `seccomp=unconfined` par `seccomp=/etc/docker/seccomp/funrun.json` dans le
   compose (le chemin est lu sur l'hôte, au lancement du conteneur).
4. Démarrer : funrun lance `funrun-sandbox --probe` et **refuse de démarrer**
   si le namespace réseau, Landlock ou le filtre du sandbox manquent. Un
   démarrage sain (`sandbox_probe` puis `listening`) valide le profil ; un
   refus ne casse rien d'autre (remettre `seccomp=unconfined`).

Pas appliqué dans cette mise en production : un profil faux empêche funrun
de démarrer, et il doit suivre chaque mise à jour de Docker. À faire après la
bascule, avec un essai sur une copie du compose.

### Suivi de funrun (page admin « Fonctions »)

`/admin/functions` du dashboard, réservée aux administrateurs. Elle ne lit
rien dans la base Convex : tant qu'elle est ouverte et visible, elle appelle
toutes les 15 s l'action Convex `funrun.snapshot`, qui interroge la gateway
(`GET /internal/funrun/snapshot`, `FUNRUN_ADMIN_SECRET`), qui relaie
`GET /admin/snapshot` de funrun (réseau interne, `FUNCTIONS_TOKEN`, sans
en-tête de compte ; le proxy utilisateur n'y accède jamais). Coût Convex nul
quand personne ne regarde, ~240 appels d'action par heure de consultation.

funrun garde lui-même l'historique, borné : compteurs par compte et par jour
(400 jours, table `measurements`, dont les issues : réussies, erreur du
programme, CPU, lecture, durée, mémoire, sandbox, annulées, budget, autres
limites, panne interne, refus pour file pleine), tendance par tranches de
5 min (24 h), 50 derniers échecs des programmes, échecs dus au service et
incidents (trois listes séparées), 20 derniers
démarrages (avec arrêt propre ou non). Écrits environ chaque minute et à
l'arrêt. Chaque incident est aussi dans les journaux (`execution_failed`,
`sandbox_crashed`, `sandbox_memory_limit`, `sandbox_killed`,
`live_index_restart`, `store_error`…, une répétition au plus par minute).
La page se lit de haut en bas : **santé** (un statut vert / orange / rouge,
les raisons et depuis quand, calculés par la page à partir de l'instantané ;
seuils listés en bas de page), **indicateurs clés** (chaque valeur face à sa
limite, avec une phrase d'explication), **courbes 24 h et 30 jours** (unité,
fenêtre, tranche et limite indiquées), **qui consomme** (comptes du jour ou
des 30 jours, programmes de la dernière heure environ, stockage, webhooks,
exports, sandboxes), **événements** (incidents, échecs dus au service,
redémarrages, et sur demande les échecs des programmes) et **réglages** en
vigueur, dont les variables de lecture transmises aux sandboxes.

Champs de l'instantané ajoutés pour cette page, tous tirés de la mémoire ou
de lignes déjà lues (aucune écriture, aucune requête lourde ; un dashboard
plus ancien les ignore, la page affiche « non disponible » face à un funrun
plus ancien) : `latency` (médiane et p95 de la durée des exécutions et du
temps de lecture, 15 min et 1 h, sur les 4 096 dernières exécutions),
`programs` (programmes les plus gourmands et les plus en échec, heure en
cours et précédente, en mémoire, perdu au redémarrage), `heldReads` (lectures
d'exécution en attente : en cours, pic, accordées, refusées),
`health.upstream` (appels au service de données : réussis, échoués, échecs
de suite, dernière publication vue), `capacity.oldestReadyAt` (plus ancien
job prêt, même requête que les files), `capacity.sandboxesStarted`,
`config.heldReadsMax`, `config.heldReadsPerAccount`,
`config.sandboxSwitches` (variables `FUNRUN_BATCH_READS`,
`HISTORY_COLUMNS_DECODER`, `TOKEN_HISTORY_*` passées aux sandboxes),
`wallMs` et `ranAttempts` (exécutions qui ont vraiment tourné : la durée
moyenne est `wallMs / ranAttempts` ; une tranche sans ce champ, enregistrée
avant, est « non mesurée ») dans chaque tranche de la tendance,
`capacity.runnable` (jobs prêts qui **pourraient** démarrer : leur compte a
une place libre, leur programme n'est pas en déploiement, le compte n'est
pas refusé — seul ce signal colore la santé), `capacity.heldBack` (jobs
retenus exprès par les limites de leur compte : exécutions parallèles,
places de replay, déploiement, compte refusé), par compte `ready`,
`oldestReadyAt` et `heldBy`, `health.upstream.gateway` (appels à la gateway
pour vérifier les comptes, comptés à part du service de données),
`health.upstream.lastEventsReadAt` et `eventsReadingSince` (dernière lecture
du flux de marché et début de la série de lectures : funrun ne lit le flux
que si un abonnement ou une fenêtre de volume en a besoin) et, dans
`capacity.cgroup`, `memoryAnonBytes`, `memoryInactiveFileBytes`, `cpuPeriods` et `cpuThrottledPeriods`
(`memory.stat` et `cpu.stat` : la mémoire du conteneur sans le cache que le noyau libère
seul, et la part des périodes où le CPU a été freiné par sa limite).

Règles de santé de la page, et pourquoi : voir l'en-tête de
`dashboard/lib/funrunHealth.ts`. En bref, seule une gêne du **service**
colore la page ; ce qu'un compte s'inflige à lui-même (sa file pleine, ses
exécutions parallèles prises, un gros replay) va dans « Qui consomme ».

**Aucune alerte automatique** : un funrun ou une gateway arrêté s'affiche en
rouge sur la page (« funrun injoignable » / « gateway injoignable », avec
l'heure de la dernière réponse), les coupures passées dans « Redémarrages » et
les trous de la courbe 24 h.

Pour l'activer : `npx convex env set GATEWAY_URL https://api.…`, puis un
secret propre à cette page, posé des deux côtés avec la même valeur :
`FUNRUN_ADMIN_SECRET` (`openssl rand -hex 32`) dans les variables de la
gateway (Coolify) et `npx convex env set FUNRUN_ADMIN_SECRET …`. Délais : la
gateway attend funrun 2 s (connexion) + 4 s (réponse), l'action Convex attend
la gateway 10 s.

### Bascule, après un déploiement funrun sain

7. Dans la gateway, mettre `FUNCTIONS_URL=http://funrun-<uuid funrun>:8790` et
   redéployer la gateway (aucun changement de code ; même `FUNCTIONS_TOKEN`).
   Contrôle : `docker exec <gateway> wget -qO- http://funrun-<uuid>:8790/health/live`.
8. Si une ancienne ressource « functions » tourne encore, l'**arrêter sans la
   supprimer** et la garder quelques jours (au moins une semaine) : rien n'est
   migré (nouvelle base, programmes à redéployer avec le SDK 0.2 ; un programme
   0.1 est refusé avec `sdk_version_unsupported`), donc elle est le seul moyen
   de refaire tourner un programme 0.1. La supprimer avec son volume seulement
   quand funrun a tourné sans souci.
9. Retour arrière : redémarrer l'ancienne ressource « functions » et remettre
   dans la gateway la `FUNCTIONS_URL` notée à l'étape 1, puis redéployer la
   gateway. Le premier déploiement de funrun n'a pas d'image précédente : un
   problème de funrun lui-même se règle par ce retour à l'ancien runtime, ou
   par un correctif. Si l'ancienne ressource n'existe plus, vider
   `FUNCTIONS_URL` (les routes `/v1/functions` répondent alors 503).

## Magasin THP2

Tout tourne en conteneurs, aucun processus hors Docker. Le compose `rust`
lance `thp2-live` (`history2 live /data/thp2`, verrou `live/run.lock`) et
`token-api`, qui monte le même volume nommé `thp2-data` en **lecture seule**.
Le collecteur ouvre une seule connexion WSS dès le démarrage et écrit les
journaux. Il supervise un processus enfant `history2 materialize`, seul
responsable des blocs et du dictionnaire, protégé par `live/writer.lock`.
Le rattrapage utilise cinq workers continus par défaut. Dès qu'une préparation
termine, son worker prend l'heure suivante, sans attendre la fin d'un lot.
Chaque worker écrit dans `tmp/archive-preparation/<heure>`. Un seul écrivain
publie les résultats du récent vers l'ancien, même si les préparations terminent
dans un autre ordre. La fenêtre contient au plus deux fois le nombre de workers,
soit dix heures en préparation ou prêtes par défaut. Si une heure lente remplit
cette fenêtre, les workers attendent une publication avant de reprendre.
`history2 live ... --archive-workers N` permet de choisir entre 1 et 8 workers.

Les archives historiques ont priorité. Les heures qui disposent d'un journal
local sont réservées au raccord : une fois la file historique vidée, le
materializer traite les journaux accumulés, les réparations et la rétention.
Il recalcule les heures manquantes pour rejoindre ensuite le présent. La collecte
WSS continue pendant tout le rattrapage dans son processus séparé ; les journaux
récents occupent donc temporairement plus d'espace et restent en préparation
pour les requêtes historiques jusqu'à leur publication.

Les workers partagent le dictionnaire d'adresses en mémoire ; sa purge attend
la fin de la file pour ne pas retirer une adresse encore utilisée. Les signatures
expirées sont supprimées après chaque publication, sans attendre la fin du
rattrapage. Une archive complète efface les trous live de son heure et acquitte
les demandes de réparation déjà enregistrées pour éviter un second import.
Chaque reprise recherche les trous internes et reconstruit les préparations non
publiées. L'image utilise glibc pour éviter la contention mémoire observée avec musl.

Chaque heure a ses propres lignes `token_days` (une par token) : combler un
trou au milieu d'une journée insère ses lignes sans relire les anciens blocs,
et les lecteurs fusionnent les bougies dans l'ordre des heures, qui est l'ordre
fournisseur. Une publication de clés échouée remet `addrs.bin` à sa longueur
validée ; une archive préparée est conservée pendant une attente de verrou
SQLite, sans nouveau téléchargement. Au redémarrage, les données d'adresses non
validées d'une ancienne version sont également tronquées à l'état de l'index.

`live/history_status.json` indique la phase et le nombre d'heures encore
absentes de l'index. Pendant une préparation, `activeHours` liste les heures en
préparation ou prêtes mais non publiées, `currentHour` désigne celle attendue pour la prochaine publication,
et `updatedMs` est rafraîchi chaque seconde. `publishing` indique la publication
dans l'index. `archive_queue` annonce la longueur de la file, le nombre de workers
et la limite `max_in_flight`. Les logs `archive_prepared` signalent une préparation terminée ;
seul `backfilled` confirme sa publication. Ce nombre exclut les réparations de trous dans une heure
déjà indexée ; la couverture de chaque réponse API reste la référence.
Une requête sur une période en préparation reçoit `503 history_preparing`
avec un message et `Retry-After: 30`. Les périodes disponibles restent lisibles.
L'image crée `/data` pour l'UID 10001 : le volume nommé hérite de ce
propriétaire à sa création.

`token-api run --thp2 /data/thp2` ne prend ni `--data` ni `--retention-days`,
et aucun RPC. La rétention (30 jours par défaut, 60 jours au plus : une valeur plus grande
de `live/retention_days` est ramenée à 60 ; fichier `live/retention_days` du
volume), la suppression des signatures après 2 h, des
journaux scellés après 2 h et des restes de `tmp/` sont gérées uniquement par
le processus de conversion. Ne jamais lancer deux `thp2-live` sur le même
volume ou deux connexions WSS PumpAPI depuis la même IP. `materialize` est une
commande interne supervisée ; ne pas la lancer indépendamment du collecteur.

### Cache des replays de token-api (`TOKEN_API_REPLAY_DIR`)

`token-api` tourne avec une racine en lecture seule (`read_only: true`) et le
magasin monté en lecture seule. Il écrit à un seul endroit : les heures
préparées des replays (`/internal/v1/replay/events` et `price-signals`, utilisés
par les replays de funrun) et les fichiers temporaires de SQLite. Le compose lui
donne pour cela un volume nommé à lui, `token-api-cache`, monté sur
`/var/cache/token-api` (le dossier existe dans l'image, propriétaire `app`,
uid 10001 : le volume hérite de ce propriétaire à sa création), avec
`TOKEN_API_REPLAY_DIR=/var/cache/token-api/replay` et
`TMPDIR=/var/cache/token-api`. Sans lui, chaque replay échouait avant la
première livraison (`replay_prepare_failed`, « Read-only file system (os
error 30) » : le défaut était `/tmp`, en lecture seule dans le conteneur).

| Variable (token-api) | Défaut | Rôle |
| --- | --- | --- |
| `TOKEN_API_REPLAY_DIR` | `/var/cache/token-api/replay` dans le compose (hors compose : le répertoire temporaire) | où les heures préparées sont écrites (`token-api-replay-<pid>/`) |
| `TOKEN_API_REPLAY_CACHE_HOURS` | 12 | heures préparées gardées (les plus anciennes sont supprimées au-delà) |

**Taille.** Mesuré sur le magasin local (heures du 11 novembre) : une heure
préparée de **tous les tokens** ≈ **125 Mo** (374 Mo pour une fenêtre d'une
heure, qui prépare aussi l'heure d'avant et celle d'après, 830 000 événements),
une heure d'**un token** très actif ≈ 1,8 Mo (14 000 événements). Avec 12
heures gardées, plus celle en préparation et celles encore lues après leur
éviction : ≈ 15 × 125 Mo ≈ 1,9 Go ; **prévoir 4 Go** sur le disque (marge ×2
pour les heures chargées). Le volume n'a pas de taille fixe : c'est
`TOKEN_API_REPLAY_CACHE_HOURS` qui la borne.

**Volume disque plutôt que tmpfs.** Un tmpfs serait compté en RAM (jusqu'à
4 Go) sur un hôte de 23 Go où funrun prend jusqu'à 9 Go et où le cache de pages
du noyau sert les lectures froides de l'index THP2 (≈ 16,5 Go) : chaque Go pris
au cache de pages ralentit les lectures historiques. Les fichiers du cache sont
écrits une fois puis lus en séquence : le disque convient, et il reste de la
place (200 Go, THP2 ≈ 55 Go à 30 jours). Le contenu est jetable : au démarrage,
token-api supprime ce qu'ont laissé les processus précédents.

**Vérification au déploiement.** Au démarrage, token-api crée le répertoire et y
écrit un fichier d'essai. S'il échoue, il journalise une seule ligne
`{"error":"replay_dir_unwritable","dir":...,"detail":...}` ; `/health/ready`
montre `"replay":{"available":false,"error":"replay_dir_unwritable"}` (sans
changer `ready` : les autres lectures n'en dépendent pas) ; et chaque requête
de replay répond aussitôt `503 replay_unavailable`
(`detail.reason = "replay_dir_unwritable"`, message explicite), que funrun
transmet tel quel sans réessayer. Après correction, redémarrer token-api (la
vérification est faite une fois par processus). Contrôle après un déploiement :
`/health/ready` doit montrer `"replay":{"available":true}`.

### Procédure de bascule vers le contrat 2

Cette procédure est à effectuer séparément ; la PR n’exécute aucune de ces
opérations sur les serveurs.

1. Conserver les tags d’images Rust et Phoenix précédents. Si l’ancienne API
   a été utilisée, sauvegarder son `serve.sqlite` avec **l’ancien binaire**
   avant de l’arrêter. Le nouveau binaire n’a plus de commande `backup`.
2. Vérifier que le volume `thp2-data` est rempli par `thp2-live`.
3. Arrêter l’ancienne API et la gateway. Remplacer le compose par la version
   actuelle, retirer les variables RPC et `RETENTION_DAYS` du service.
4. Démarrer l’API puis la gateway du **contrat 2**. Vérifier `/health/live`,
   `/health/ready` et `/internal/v1/contract`. La gateway attend
   `X-Contract-Version: 2` ; elle refuse le contrat 1.
5. Vérifier une page historique, sa couverture et une réception WebSocket.
   Les anciens curseurs et les séquences de publication ne sont pas repris.
   Le lecteur live commence après les trames déjà présentes, sans replay.
6. Après validation et expiration du besoin de rollback, l’ancienne copie
   `serve.sqlite`, ses fichiers WAL/SHM et son ancien volume peuvent être
   supprimés par l’opérateur. **Aucune suppression automatique** : le service
   ne les ouvre plus. Tant qu’ils restent sur disque, leur espace n’est pas libéré.

Il n’y a pas de migration SQLite de service : cette base a été retirée.
Aucun fichier THP2 ni schéma du collecteur n’est modifié. Le lecteur refuse un
format autre que THP2 ou une version d’index inconnue. Une restauration de
l’ancienne image seule ne restaure pas les garanties du contrat 1 : restaurer
ensemble l’ancienne gateway, sa configuration RPC et la sauvegarde de service.

### Bascule vers le stockage v2 (`wallets.t2`)

Cette PR ne fait **aucune** de ces opérations sur le serveur. Les commandes
`history2` se lancent dans un conteneur de l'image Rust **neuve** qui monte le
volume en écriture, par exemple :

```sh
V=<uuid>_thp2-data          # docker volume ls | grep thp2-data
IMG=ghcr.io/johannc-dev/token-history-rust:<sha-neuf>
run() { docker run --rm -v "$V":/data --user 10001 "$IMG" history2 "$@"; }
sh_() { docker run --rm -v "$V":/data --user 10001 alpine sh -c "$1"; }
```

Durées : mesurées en local sur 24 vraies heures copiées de la prod et sur un
index à l'échelle de la prod (détails dans
[WALLET_READ_COST.md § 9](WALLET_READ_COST.md#9-résultats-de-la-refonte)), puis
extrapolées à 729 heures avec une prod 1,3 fois plus lente.

**Ce que tous les clients voient** : à la bascule, tout curseur de liste déjà
remis expire (`409 cursor_expired`), car le format de la révision des heures
change ; un curseur expire encore une fois quand `upgrade-hours` redécoupe son
heure (étape 2). Les clients recommencent la pagination, comme après une
réparation.

0. **Avant le déploiement.**
   - **Vérifier la rétention** : le nouveau binaire garde 30 jours par défaut,
     comme la prod aujourd'hui. Un fichier `live/retention_days` resté à une
     autre valeur la remplace (plafonnée à 60) : le lire, et le remettre à 30
     s'il dit autre chose, sinon un rattrapage d'archives démarrerait en
     concurrence avec l'étape 2.
     `sh_ 'cat /data/thp2/live/retention_days 2>/dev/null; echo 30 > /data/thp2/live/retention_days'`.
   - **Sauvegarder l'index version 0**, collecteur arrêté (arrêter `thp2-live`
     dans Coolify ; l'API peut tourner) :
     `sh_ 'apk add -q sqlite >/dev/null; sqlite3 /data/thp2/index.sqlite ".backup /data/index-v0.sqlite"'`.
     Il faut l'espace de l'index (≈ 16,5 Go). C'est la seule voie de retour
     arrière : voir l'étape 1.
   *Interruption* : sans effet ; une sauvegarde interrompue est à refaire.
1. **Déployer funrun, puis l'image Rust** (compose `rust` : `thp2-live`,
   `token-api`, `thp2-order`), dans cet ordre (voir « Ordre des
   déploiements » plus bas). Le nouveau funrun lit le même volume : avant la
   mise à niveau de l'index, ses lectures répondent `history_unavailable`
   (quelques minutes). L'ancien funrun, lui, ne sait lire ni l'index
   version 1 ni `wallets.t2` version 3 : il ne doit jamais tourner face au
   nouveau collecteur. Au démarrage, `thp2-live`
   passe l'index en version 1 en **une transaction de 20 à 40 s** (colonne
   `hours.blocks_file`, `token_days` recopié avec `hod = -1`) : pendant ce
   temps l'API répond `503 storage_busy` et les clients réessaient. **Espace
   temporaire : ≈ 4 Go libres** (la copie de `token_days`, ≈ 1,75 Go, plus son
   journal ; l'index ne rétrécit qu'à l'étape 4). Il vide ensuite `tmp/`,
   puis scelle les heures suivantes avec leur `wallets.t2`. Vérifier dans les
   journaux de `thp2-live` : `tmp_bytes_freed` au démarrage, puis `"sealed"`
   avec `wallet_file_bytes` et `index_seconds`. Tant que l'étape 2 n'est pas
   faite, les lectures wallet des anciennes heures parcourent tous les blocs
   de l'heure : résultats justes, mais lents (`429 query_work_limit` possible
   sur plusieurs heures).
   *Interruption* : la mise à niveau est une seule transaction ; interrompue,
   elle est annulée et refaite au démarrage suivant.
   *Retour arrière* (jusqu'à l'étape 4 seulement) : arrêter `thp2-live`,
   remettre la sauvegarde
   (`sh_ 'cp /data/index-v0.sqlite /data/thp2/index.sqlite'`), redéployer
   l'ancienne image. Les fichiers `blocks.t2` des anciennes heures sont
   intacts jusqu'à l'étape 4, **sauf ceux des heures déjà redécoupées par
   l'étape 2**, qui pointent vers le nouveau fichier : ne revenir en arrière
   qu'avant l'étape 2, ou accepter de réimporter ces heures depuis leurs
   archives (`remove-hours` avec l'ancienne image). Les heures scellées par la
   nouvelle image ne sont pas dans la sauvegarde : l'ancien collecteur les
   réimporte depuis les archives (ses dossiers sont écrasés). La recompression
   (P4) ne démarre qu'après l'étape 4.
2. **Mettre toutes les heures au format v2** — une lecture de chaque heure :
   blocs redécoupés à 2 048 lignes au plus (zstd 19 pour les heures de plus de
   48 h), `wallets.t2` construit, y compris pour les heures du 10 au 24 octobre
   que `wallet_trades` n'a jamais couvertes. Collecteur et API en marche :
   `run upgrade-hours /data/thp2 --workers 2` (`build-wallet-files` est le même
   nom). Lectures courtes de l'index, un commit court par heure redécoupée,
   fichiers écrits puis renommés, priorité CPU et E/S basse, une seule
   commande à la fois (verrou `live/build-wallet-files.lock`).
   **Durée : ≈ 9 h 30 avec `--workers 2`** pour 729 heures (72 s de CPU par
   heure mesurées, × 1,3 ; ≈ 4 h 45 avec 4 workers si quatre cœurs sont
   libres), ≈ 220 Mo de RAM par worker. **Espace : ≈ +24 Go** (≈ 37 Mo de
   `wallets.t2` par heure depuis que les copies gardent réserves, frais et
   signataire, blocs −3,5 %) ; prévoir ≥ 28 Go libres. Les `wallets.t2` de
   version 2 (avant ces champs) sont ignorés à la lecture et refaits par cette
   même passe : ne pas lancer l'étape 2 avec une image plus ancienne.
   L'ordre on-chain (`order.t2`) n'est pas touché par cette passe : il reste
   valable (les lignes gardent leur numéro). Pendant la réécriture d'une heure, ses
   deux fichiers de blocs coexistent : ≈ 2 × 40 Mo par worker en plus.
   *Interruption* (Ctrl-C, redémarrage) : relancer la même commande ; les
   heures faites sont sautées (plus aucun bloc au-dessus de 2 048 lignes et un
   `wallets.t2` courant), une heure interrompue avant son commit est refaite
   depuis son ancien fichier, qui n'est supprimé qu'après le commit ; les
   temporaires d'une passe tuée sont nettoyés au démarrage suivant du
   collecteur. Une heure en erreur est journalisée (`upgrade_error`) et
   comptée dans `failed` ; la passe continue.
3. **Vérifier.** Relancer la commande : `"hours_cut": 0`, `"built": 0`,
   `"hours_remaining": 0`, `"failed": []`. Puis `run top /data/thp2` (liste de
   wallets) et une page `/internal/v1/wallets/<w>/operations` d'un bot sur 24 h :
   `workCost` montre `walletFileHours` > 0 et peu de `blocksRead`. Facultatif,
   sur quelques heures : `history2 verify` (contrôle complet, long).
   *Interruption* : sans effet.
4. **Retirer les anciennes tables et compacter l'index**, collecteur arrêté
   (l'API peut tourner) : arrêter `thp2-live` dans Coolify, puis
   `run drop-wallet-tables /data/thp2`, puis redémarrer `thp2-live`. La
   commande refuse de tourner si le collecteur tient ses verrous, si une heure
   n'est pas passée par l'étape 2, si un `index.sqlite-journal` existe (écriture
   du collecteur à récupérer : le démarrer une fois puis l'arrêter), ou si
   l'espace libre ne couvre pas la copie : **prévoir ≥ 5 Go libres** (la
   copie compacte des tables gardées, ≈ 3,5 Go, plus son journal ; la
   commande vérifie l'estimation exacte avant d'écrire). Elle écrit
   `index.sqlite.compact` sous une transaction de lecture, vérifie les comptes
   de lignes et `quick_check`, puis la renomme sur `index.sqlite`. **Durée : 1
   à 2 min** (38,7 s mesurées à l'échelle de la prod). Les lecteurs ne sont
   jamais bloqués : l'API sert l'ancien index, puis la copie. Une connexion
   encore ouverte sur l'ancien fichier continue de le lire (tous les lecteurs
   sont en lecture seule et ne créent jamais de journal ; le pool de funrun
   rouvre les connexions dont l'inode a changé, `token-api` ouvre une
   connexion par requête) ; le seul écrivain, le collecteur, est arrêté, et
   aucun journal ne peut exister au moment du renommage. Collecteur arrêté,
   rien n'est collecté : la coupure est enregistrée comme trou au redémarrage
   et réparée par l'archive de l'heure, comme à toute mise à jour.
   *Interruption* : sur toute erreur ou à l'arrêt du processus avant le
   renommage, l'ancien index reste en place et intact ; la copie est supprimée
   (ou le sera par la relance). Le renommage est atomique. Après cette étape,
   la sauvegarde de l'étape 0 ne sert plus et peut être supprimée
   (`sh_ 'rm /data/index-v0.sqlite'`).
   Ensuite `thp2-live` reprend et la recompression des heures de plus de
   48 h qui ne le sont pas encore commence (une heure par passe quand il est à
   jour ; après l'étape 2 il ne reste que les heures récentes). *Interruption
   de la recompression* : un fichier temporaire, ou l'ancien fichier de blocs
   resté après le commit, sont retirés au démarrage suivant ; si le fichier
   que l'index désigne manquait (perte de courant), rien n'est supprimé et
   l'heure est repointée vers l'autre fichier quand il contient ses blocs
   (`"hours_relocated"`), sinon un incident est journalisé (`"incident"`).
5. **Plus tard, si besoin : passer à 60 jours** (le maximum prévu) :
   `sh_ 'echo 60 > /data/thp2/live/retention_days'`. Le materializer rattrape
   alors les archives des 30 jours manquants, des plus récentes aux plus
   anciennes, avec leurs `wallets.t2`. **Pendant ce rattrapage, les heures
   live ne sont pas scellées** (la file des archives passe d'abord) : leurs
   journaux restent servis depuis `live/`, mais au-delà des 6 heures ouvertes
   les plus récentes (`MAX_OPEN_HOURS`), les plus anciennes ne sont plus
   servies (couverture incomplète) jusqu'à la fin du rattrapage. À ≈ 150 à
   175 s de préparation par heure d'archive et par worker (scellement mesuré
   × 1,3), 5 workers mettent ≈ 7 h pour 720 heures : le faire en période
   creuse, ou par paliers (`echo 45`, puis `60`) pour borner chaque attente.
   `thp2-order` contrôle ensuite la finalité de ces heures (quelques
   minutes). Rien de
   cela n'est nécessaire à la bascule, qui reste à 30 jours.
   *Interruption* : reprise automatique au redémarrage.
6. **Supprimer les restes du 7 octobre dans `tmp/`** (4,0 Go). Le premier
   démarrage de l'étape 1 les a déjà supprimés (`tmp/` est vidé au
   démarrage du materializer) : vérifier avec `sh_ 'du -sh /data/thp2/tmp'`.
   S'il en reste (ancienne image redéployée entre-temps), les supprimer
   collecteur arrêté : `sh_ 'rm -rf /data/thp2/tmp/2026-10-07-*'`.
   *Interruption* : sans effet.

Espace attendu : −10 Go de journaux scellés dans les 2 h qui suivent l'étape 1,
−4 Go de `tmp/` au démarrage, +16,5 Go de sauvegarde (étape 0, rendus à
l'étape 4), +17 Go à l'étape 2, −13 Go environ à l'étape 4, puis la
croissance vers ≈ 55 Go à 30 jours (≈ 110 Go si la rétention passe un jour à
60 jours, le maximum ; WALLET_READ_COST.md § 9.6).

### Ordre on-chain (`order.t2`)

Service `thp2-order` du compose `rust` :
`nice -n 10 history2 order-hours /data/thp2 --loop 60`. **Par défaut il ne
fait que le contrôle de finalité** (`ORDER_SOURCE` vide = `finality`) : pour
chaque heure, `getBlocks` sur des RPC publics gratuits (`ORDER_RPC_URLS`, par
défaut PublicNode puis `api.mainnet-beta.solana.com`) donne les slots qui ont
un bloc finalisé ; les lignes des autres slots sont marquées `notFinalized`
(trades fantômes), les autres gardent l'ordre du fournisseur. Une ou deux
à dix requêtes par heure : le rattrapage prend **quelques minutes pour les
3 derniers jours, ≈ 10 à 12 h pour les 30 jours** (mesuré le 10 novembre : les ~3 derniers jours sont chez PublicNode, une
requête par heure, quelques secondes ; plus vieux, seul le RPC public de
Solana répond, par paquets de 1 000 slots, ≈ 1 min par heure), ≈ 10 Mo de réseau. L'ordre complet SQD (décrit ci-dessous) ne tourne
qu'avec `ORDER_SOURCE=sqd` ; la réception de nos propres shreds
(`feat/order-own-shreds`) est en pause, gardée pour plus tard. Même image et même
volume `thp2-data` que `thp2-live`, **monté en lecture seule**, plus le seul
sous-dossier `thp2/order` du volume monté par-dessus en écriture (`subpath`
de Compose : Docker Engine ≥ 26, Compose ≥ 2.26) ; conteneur `read_only`,
`depends_on: thp2-live`, `restart: unless-stopped`, `stop_grace_period: 30s`,
pas de healthcheck (comme `thp2-live`). Il n'écrit donc que
`order/<heure>/order.t2` (nom temporaire, synchronisé, renommé, puis
revérifié contre la ligne `hours`), sous son propre verrou
`order/order-hours.lock`. Les lecteurs (token-api, funrun, `upgrade-hours`)
lisent `order/<heure>/order.t2`, et encore `hours/<heure>/order.t2` s'il
n'y a que celui-là (fichiers écrits avant ce changement). `thp2-live` crée
`/data/thp2/order` dès son démarrage et supprime l'ordre des heures qu'il
retire (rétention, `remove-hours`, nouveau scellement) ; son balayage de
démarrage retire les dossiers `order/<heure>` d'heures disparues.
Détail : [ORDER.md](ORDER.md#bascule-en-prod).

**Avant le premier déploiement qui contient `order/`** : Docker refuse un
`subpath` qui n'existe pas encore. `thp2-live` le crée au démarrage, mais
`thp2-order` peut être créé avant : le créer une fois à la main,
`docker run --rm -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data alpine mkdir -p /data/thp2/order`
(ou relancer le déploiement s'il a échoué sur ce point).

**Avant le premier déploiement qui contient ce service**, réinstaller
`scripts/coolify-service-status.sh` sur Contabo sous
`/usr/local/bin/zyrk-deploy-status` (root, mode 755) : sa liste de conteneurs
« rust » inclut maintenant `thp2-order`. Avec l'ancien script, la vérification
CI ne voit jamais `thp2-order` (`scripts/coolify-deploy.py` l'attend dans
`SERVICES`) et le déploiement rust échoue par délai dépassé, sans rien casser.
La nouvelle version du script est compatible avec l'ancien compose (un
conteneur absent n'est pas listé).

- **Réseau, mode finalité (défaut)** : sortie HTTPS vers
  `solana-rpc.publicnode.com` et `api.mainnet-beta.solana.com`, ≈ 10 Mo en
  tout. Pause de 250 ms entre requêtes, RPC suivant en cas d'erreur ou de
  surcharge, jamais un slot déclaré sauté avant que le RPC le dise finalisé
  (`getSlot` finalisé ≥ fin de la plage + 75 slots).
- **Réseau, mode SQD (optionnel)** : sortie HTTPS vers `portal.sqd.dev`
  (portail SQD public, sans clé ; offre gratuite non commerciale selon sa page
  de tarifs). Mesuré le 10 novembre : 0,86 à 1,04 Go lus par heure de données
  (heures du 7 novembre, 13 h à 15 h ; l'ancienne mesure de 480 Mo date d'une
  heure plus calme). Compter **≈ 1 Go par heure : ≈ 720 Go pour le
  rattrapage des 30 jours de la bascule**, puis ≈ 24 Go par jour.
- **Mémoire** : ~400 Mo mesurés ; plafond `mem_limit: 1g`.
- **CPU** : `cpus: 1.0` et `nice -n 10` : le rattrapage ne prend jamais plus
  d'un cœur et cède la priorité à `thp2-live` et `token-api`. Le travail est
  surtout réseau (portail limité à 20 requêtes/10 s) ; un plafond plus haut
  n'accélérerait guère.
- **Premier rattrapage (mode SQD seulement)** : les heures récentes d'abord (une heure scellée est
  ordonnée ~5 min après son scellement), puis les anciennes : ~2,5 jours pour
  30 jours de données à 3 connexions (la rétention de la prod : c'est le
  rattrapage de la bascule), ~5 jours pour 60 jours. Pendant ce
  temps, l'API sert `flags: ["unknownNotCovered"]` pour les heures pas encore
  ordonnées ([API.md](API.md#ordre-on-chain)).
- **Journaux** : une ligne JSON par heure ordonnée (`known`, `no_match`,
  `chain_trades_unmatched`, octets) ; une heure en erreur est journalisée et
  reprise à la passe suivante (60 s).

Cohabitation, vérifiée dans le code :

- `thp2-live` (scellement, réparation) supprime `order.t2` de l'heure qu'il
  réécrit ; un `order.t2` calculé pendant ce temps porte l'ancienne
  `order_revision` : les lecteurs l'ignorent et `order-hours` le refait à sa
  passe suivante. Un fichier écrit après une suppression d'heure est retiré par
  `order-hours` lui-même (revérification après le renommage).
- La rétention de `thp2-live` supprime le répertoire de l'heure, `order.t2`
  compris (testé). `order.t2.tmp` abandonné (arrêt pendant l'écriture) est
  balayé avec les autres temporaires de plus d'une heure.
- `upgrade-hours` (redécoupage, recompression) ne change ni les lignes ni
  leur numéro : `order.t2` reste valable ; aucun fichier commun, aucun verrou
  partagé nécessaire.
- Un redéploiement du compose redémarre `thp2-order` : il reprend où il en
  était (les heures sans `order.t2` courant).
- **Ne pas lancer `history2 order-hours` à la main pendant que `thp2-order`
  tourne** : la commande prend le même verrou (`order/order-hours.lock`) et
  s'arrête aussitôt en erreur. Pour recalculer une heure (`--force`,
  `--hours`), arrêter d'abord `thp2-order` dans Coolify, puis le redémarrer.

### Réparation automatique des trades manquants (`thp2-repair`)

Service `thp2-repair` du compose `rust` :
`nice -n 15 history2 chain-repair /data/thp2 --loop 300`. **Éteint par
défaut** : tant que `TOKEN_HISTORY_CHAIN_REPAIR` n'est pas `on`, il écrit
`live/chain-repair/status.json` (`"enabled": false`) et attend sans rien
faire. Allumé, il lit chaque heure scellée une fois (dès que `thp2-order` a
écrit son `order.t2`, ou 3 h après la fin de l'heure sans lui), dans l'ordre,
à partir de la plus récente au premier passage (pas de rattrapage du passé :
pour le passé, `history2 chain-backfill`), cherche sur la chaîne les trades
que PumpAPI n'a pas envoyés et les ajoute au patch de l'heure
(`live/relanded/<heure>.jsonl`), comme `chain-backfill` ; `thp2-live`
rescelle l'heure (demande `<heure> chain:<sha8>`) une fois que son patch n'a
pas changé depuis `TOKEN_HISTORY_CHAIN_REPAIR_SETTLE_MIN` minutes (120 par
défaut : plusieurs passages groupés en un seul rescellement). Détail :
[ORDER.md](ORDER.md#réparation-automatique).

Variables (toutes facultatives) :

| Variable | Défaut | Rôle |
| --- | --- | --- |
| `TOKEN_HISTORY_CHAIN_REPAIR` | `off` | `on` pour l'allumer |
| `CHAIN_RPC_URLS` | vide | RPC Solana (virgules), par exemple une URL Helius avec clé ; vide : `ORDER_RPC_URLS`, sinon PublicNode puis `api.mainnet-beta.solana.com` |
| `TOKEN_HISTORY_CHAIN_REPAIR_RPH` | `1200` | requêtes RPC par heure au plus (seau d'une heure) |
| `TOKEN_HISTORY_CHAIN_REPAIR_SETTLE_MIN` | `120` | minutes sans changement du patch avant de demander le rescellement |
| `TOKEN_HISTORY_CHAIN_REPAIR_POOL_HOURS` | `72` | durée de garde de la dernière ligne de chaque pool (ruptures entre heures) |
| `TOKEN_HISTORY_CHAIN_REPAIR_CACHE_GB` | `3` | copies d'archives gardées pour les rescellements (`live/archive-cache`) |

Pourquoi un service à part et non une boucle de `thp2-live` ou un mode de
`thp2-order` : les appels RPC peuvent attendre plusieurs minutes (RPC
surchargé, 15 min au plus) et lire une heure entière prend de la mémoire et
du CPU ; dans `thp2-live` cela retarderait les scellements, dans
`thp2-order` l'ordre des nouvelles heures. Un conteneur à part, plafonné
(`cpus: 0.5`, `mem_limit: 1g`, `nice -n 15`), ne peut gêner ni la collecte ni
l'ordre, et s'éteint par une variable. Il écrit seulement sous `thp2/live`
(monté en écriture par-dessus le magasin en lecture seule) et `thp2/index`
(fichier `-shm` des lecteurs), sous le même utilisateur que `thp2-live`
(vérifié au démarrage).

Coût estimé par heure (pas de mesure en prod ; à suivre dans `status.json`) :

- **RPC** : une heure normale donne quelques ruptures isolées (≈ 4 100 par mois
  au recensement de novembre, ≈ 6 par heure), un slot sauté toutes les 3 h
  environ et rarement un bloc jamais envoyé : ≈ 30 à 80 requêtes
  (`getSignaturesForAddress` puis `getTransaction` par rupture,
  `getTransaction` et `getBlock` (signatures) par transaction ré-atterrie,
  `getBlocks` par rupture courte, `getBlock` complet par bloc manquant). Un
  redémarrage du fournisseur (≈ 15 000 ruptures) est absorbé au rythme du
  budget : ≈ 300 à 400 candidats par heure à 1 200 requêtes, soit 1 à 2 jours ;
  au-delà de 50 000 candidats en attente, ceux d'une heure sont abandonnés
  (comptés : `dropped_queue_full_total`, à rattraper par `chain-backfill`).
- **CPU** : lecture de l'heure (décodage de tous ses blocs) ≈ 10 à 40 s d'un
  cœur à `nice 15` ; construction des lignes : relecture de l'archive de
  l'heure du bloc (≈ 30 à 60 s).
- **Réseau / disque** : chaque heure patchée télécharge son archive
  (0,3 à 0,6 Go), gardée dans `live/archive-cache` pour le rescellement qui la
  consomme ; travail dans `live/chain-repair` (transactions et listes de
  blocs gardées 7 jours, journal compacté au-delà de 32 Mo) : quelques
  dizaines de Mo.
- **Rescellements** : au plus un par heure patchée (`thp2-live` : quelques
  minutes, puis `order.t2`, `derived/` et instantanés refaits). Si la plupart
  des heures ont une ligne réparée, c'est jusqu'à 24 rescellements par jour.

Suivi : une ligne JSON par heure lue (`chain_repair_hour` : lignes, ruptures,
dont entre heures, inversions de sens, paires réordonnées, ruptures
d'arrondi, autour d'un fantôme, sans signature, slots fantômes, blocs
manquants, candidats) et par passage (`chain_repair_pass`) ;
`live/chain-repair/status.json` : prochaine heure, file d'attente, jetons
restants, compteurs des 24 dernières heures, blocs manquants écartés
(`missed_dropped_cap_total` : au-delà de 24 par heure ;
`missed_spans_skipped_cap_total` / `missed_spans_skipped_budget_total` :
ruptures courtes non parcourues, plafond ou budget), heures en erreur
(`hour_errors`) et heures passées (`hours_passed_total`). Une candidate
qui échoue 3 fois sur au moins 6 h, ou qui n'aboutit toujours pas 48 h après
sa première recherche, ou une transaction trouvée mais pas construite après
48 h, est abandonnée (notée dans `live/chain-repair/notes.jsonl`). Ne
comptent pas comme échecs (nouvel essai espacé, de 10 min à 2 h) : RPC
saturé ou en panne, plafond de pages d'une rupture, archive pas encore
publiée (une candidate ré-atterrie sans signatures n'est jamais terminée
sans ses lignes fantômes). Une heure dont la lecture échoue 3 fois, sur au
moins 30 min, est passée (notée dans `status.json`, `hours_skipped`) puis
relue seule toutes les 6 h, jusqu'à 7 jours ; un RPC qui refuse la clé
(HTTP 401/403) arrête le passage sans compter d'échec. Une erreur de
construction ne coûte que le passage ; les heures patchées sont enregistrées
dès l'écriture du patch (et retrouvées depuis le journal après une coupure).
Le service ne demande le rescellement que des patchs qu'il a écrits : un
patch qui contient aussi des lignes d'un `chain-backfill --no-request`
manuel pas encore demandé n'est pas demandé par le service
(`reseal_held` dans `status.json`) tant que quelqu'un ne l'a pas demandé.

**Avant le premier déploiement qui contient ce service** : coller le compose
`deploy/rust.compose.yml` dans Coolify (la CI ne le met pas à jour) et
réinstaller `scripts/coolify-service-status.sh` sur Contabo
(`/usr/local/bin/zyrk-deploy-status`) : sa liste inclut `thp2-repair`, que
`scripts/coolify-deploy.py` attend. `thp2/live` existe déjà (créé par
`thp2-live`).

### Réimport des heures passées (`rebuild-hours`)

Quand l'import d'une archive apprend à produire quelque chose de nouveau
(par exemple les sauts de routeur : `recipient` / `source` et les transferts
`routerHop`), les heures déjà scellées ne l'ont pas. `rebuild-hours` demande
à `thp2-live` de les réimporter depuis leur archive PumpAPI, une par une, sans
jamais retarder la collecte :

```sh
# dans le conteneur thp2-live (même utilisateur que le magasin, uid 10001)
history2 rebuild-hours /data/thp2 --from 2026-11-01-00 --to 2026-11-30-23 --id r1 --dry-run
history2 rebuild-hours /data/thp2 --from 2026-11-01-00 --to 2026-11-30-23 --id r1
```

La commande ajoute une ligne `<heure> rebuild:r1` à `live/repair_requests`
par heure stockée de la plage (la plus récente d'abord) et affiche combien.
Elle saute les heures pas stockées, encore ouvertes (journal du direct
présent), hors de la rétention, ou déjà demandées avec le même `--id`.
`--dry-run` compte sans rien écrire. L'`--id` (1 à 16 lettres, chiffres, `-`
ou `_`) est choisi par l'opérateur : relancer avec le même id ne redemande
rien ; un nouvel id (`r2`) redemande tout, même les heures déjà réparées ou
déjà réimportées.

`thp2-live` traite ces demandes comme une réparation de trou (même import :
patch de la chaîne `live/relanded/` et lignes du direct gardées), et les
marque faites dans `live/repaired`. Règles de priorité :

- une seule réimportation par passage, et seulement si aucune heure du direct
  n'attend son scellement et qu'aucune demande de trou ou de patch de chaîne
  n'est prête (elles passent toujours d'abord) ;
- jamais dans les 15 minutes avant le scellement de l'heure suivante du
  direct (hh:03:30) : une réimportation prend quelques minutes ;
- un écart d'au moins `TOKEN_HISTORY_REBUILD_MIN_GAP_S` secondes (120 par
  défaut) entre la fin d'une réimportation et le début de la suivante. Pour
  la changer, ajouter la variable à `environment` du service `thp2-live`
  (compose `rust`, collé dans Coolify) ;
- une heure sortie de la rétention n'est jamais ramenée (demande marquée
  faite sans import) ; une heure pas encore stockée attend son scellement ;
- une réimportation qui échoue est réessayée plus tard, après une attente qui
  double à chaque échec (10 min, 20 min, … 6 h au plus). Un échec passager
  (réseau, fournisseur qui ne répond pas ou répond 5xx/408/429, disque plein,
  index occupé) ne compte pas pour l'abandon ; une archive qui ne se décode
  pas (zstd, données invalides, fin inattendue) ou un 4xx est un échec
  durable. Abandon (`rebuild_given_up` dans les journaux, avec la raison)
  après trois échecs durables ou vingt essais en tout. État dans
  `live/rebuild_state.json` (une erreur d'écriture est journalisée,
  `rebuild_state_error`, sans arrêter le passage) ;
- une archive pas encore publiée ne bloque que son heure : elle est
  recherchée toutes les 30 minutes, les autres continuent. Un manifeste
  illisible (fournisseur en panne ou lent : 45 s au plus par lecture, chaque
  manifeste de jour lu une fois par passage) arrête la recherche des
  réimportations pour ce passage. Dans les deux cas, au bout de 3 jours la
  demande est marquée faite sans import (`rebuild_given_up`,
  `no_archive_3_days` ou `manifest_error_3_days`) : l'index wallet d'un jour
  n'attend donc jamais plus de 3 jours de plus (plus les attentes des
  échecs, 20 essais au plus) ;
- durée d'une réimportation : quelques minutes d'habitude ; le
  téléchargement est borné à 30 minutes par essai, 4 essais. Une panne du
  fournisseur pendant un téléchargement peut donc retarder le scellement
  suivant du direct (comme pour une réparation de trou) ; le journal du
  direct garde tout, rien n'est perdu.

Ce que voit un lecteur : comme pour une réparation, la nouvelle heure est
préparée à côté de l'ancienne ; l'ancienne n'est retirée que pour l'échange
(quelques secondes, pendant lesquelles l'heure est absente), puis la nouvelle
est publiée.

Index des wallets par jour (`days/`) : chaque réimportation retire l'index
de son jour. Tant qu'un jour a des réimportations en attente, son index n'est
pas reconstruit (les lectures de ce jour passent par les heures, plus lentes
pour un wallet très actif) ; il l'est une fois, à la fin. Les demandes étant
servies de la plus récente à la plus ancienne, les 24 heures d'un jour se
suivent (environ 3 heures par jour).

Burns : la réimportation retire `burns/<heure>/burns.t2` ; `thp2-burns` le
refait depuis SQD Portal (une à quelques requêtes par heure, espacées de
`BURNS_MIN_INTERVAL_MS`), puis `thp2-snapshots` reconstruit l'heure et les
suivantes s'il l'attendait déjà depuis plus de `--burns-wait-min`.

Coût mesuré (2026-12-01, heure 2026-11-01-00 : archive de 564 Mo, 1,03 M
lignes) : environ 3,5 minutes d'un cœur (205 s CPU, 1,1 Go de RSS). En
novembre, une archive pèse 540 à 690 Mo. Avec les règles ci-dessus, compter
environ 8 heures réimportées par heure, soit 3 à 4 jours et ~430 Go
téléchargés pour 720 heures. Une heure réimportée perd ses fichiers dérivés
(`order.t2` refait par `thp2-order` sur RPC, `derived/` par `thp2-derived` et
`thp2-snapshots`, burns par `thp2-burns`) et l'index wallet de son jour : ce
travail s'ajoute (non mesuré). Comme toute réparation, les curseurs sur ces heures reçoivent
`409 cursor_expired`. Suivi : lignes `rebuilt_from_archive` des journaux de
`thp2-live`, et `grep -c rebuild:r1 live/repaired`.

### Colonnes pré-décodées (`derived/`)

Service `thp2-derived` du compose `rust` :
`nice -n 10 thp2-derived fill /data/thp2 --loop 60`. Il écrit, pour chaque
heure scellée, `derived/<heure>/cols.t2` (≈ 10 Mo par heure, ≈ 12,5 Go à
30 jours, ≈ 25 Go à 60 jours), que `ctx.compute` lit au lieu de décoder les
blocs de l'heure. Rien n'attend ces fichiers : sans eux, l'heure est lue
depuis ses blocs, avec le même résultat. Même montage que `thp2-order` :
le magasin **en lecture seule**, seul le sous-dossier `thp2/derived` en
écriture (`subpath`), conteneur `read_only`, `cpus: 1.0`,
`mem_limit: 768m` (≈ 300 Mo mesurés), pas de healthcheck, sous son verrou
`derived/fill.lock` (une seule passe à la fois, service ou commande à la
main).

**Avant le premier déploiement qui contient ce service** :

1. Créer le dossier une fois, **en utilisateur 10001** (propriétaire du
   volume, l'utilisateur `app` de l'image) : Docker refuse un `subpath` qui
   n'existe pas, et `thp2-derived` peut démarrer avant que `thp2-live` le
   crée. Un dossier créé par root resterait illisible en écriture pour lui.
   `docker run --rm -u 10001:10001 -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data alpine mkdir -p /data/thp2/derived`
   puis `ls -ld /data/thp2/derived` (propriétaire 10001).
2. Réinstaller `scripts/coolify-service-status.sh` sur Contabo
   (`/usr/local/bin/zyrk-deploy-status`, root, 755) : sa liste « rust »
   inclut maintenant `thp2-derived` ; avec l'ancien script la CI ne le voit
   jamais et le déploiement rust échoue par délai dépassé, sans rien casser.

**Ordre** : le collecteur (`thp2-live`) de cette version **d'abord** (c'est le
cas dans le même compose : `depends_on`). C'est lui qui calcule
`hours.content_hash` à chaque scellement et qui efface `derived/<heure>/`
quand il réécrit ou retire une heure (scellement, réparation,
`remove-hours`, rétention, fichier de blocs retrouvé) ; son balayage de
démarrage retire les dossiers d'heures disparues et les `cols.build.t2`
abandonnés. **Ne jamais revenir à un collecteur plus ancien** tant que
`derived/` existe : il ne sait ni effacer ces fichiers ni écrire le
`content_hash`, et une heure qu'il rescellerait avec le même nom, le même
nombre de lignes, les mêmes blocs et le même reçu mais d'autres lignes
garderait un fichier que les lecteurs croiraient à jour. Pour revenir en
arrière quand même : arrêter `thp2-derived`, vider le dossier
(`rm -rf /data/thp2/derived/*`, en 10001), puis démarrer l'ancien
collecteur.

**Heures scellées avant ce changement** : elles n'ont pas de
`content_hash` (NULL) ; leurs fichiers n'en enregistrent pas non plus. Ce qui
les protège : un fichier n'est lu que si la révision de l'heure, son
découpage en blocs, la version du format et celle des règles du lecteur sont
celles du fichier ; tout nouveau scellement d'une telle heure par ce
collecteur écrit un `content_hash`, ce qui rend le fichier périmé (il est
refait) ; et elles sortent de la rétention en 30 à 60 jours. Le seul risque
est le retour à un ancien collecteur ci-dessus. Pas de remplissage de fond
du `content_hash` : il faudrait relire et rehacher toutes les lignes de chaque
heure comme le scellement (une lecture complète du magasin, par le seul
écrivain de l'index) pour un risque que la règle ci-dessus écarte déjà.

**Rattrapage** : au premier démarrage, `thp2-derived` écrit les fichiers de
toutes les heures, les plus récentes d'abord : ≈ 1,8 s de CPU par heure
(un cœur, `nice`), ≈ 2 Go de blocs lus par jour d'heures : **≈ 25 min de
CPU pour 30 jours, ≈ 50 min pour 60 jours**, quelques heures en tout à
basse priorité ; ≈ 12,5 Go écrits à 30 jours. Les heures de plus de 3 h
quittent le cache de pages une fois lues, pour ne pas chasser ce que lit
`token-api`. **Si `upgrade-hours` (redécoupage des blocs) n'a pas encore
été passé sur toutes les heures, le passer d'abord** et arrêter
`thp2-derived` dans Coolify en attendant (*Stop*) : un redécoupage change le
découpage en blocs, chaque fichier écrit avant serait périmé et refait.

**Changement de format** : une version qui change le format des fichiers
(`derived::VERSION`) ou les règles du lecteur (`derived::RULES`) rend tous
les fichiers écrits avant périmés : `thp2-derived` les refait tous, les plus
récents d'abord, comme au premier rattrapage (≈ 45 min de CPU pour 30 jours
mesurés en prod le 13/11, à basse priorité), et en attendant chaque heure
se lit depuis ses blocs (même résultat). Le format 3 ajoute aussi
`summary.t2` (résumé de l'heure pour `volumeSearch` et `tokenTotals`).
Rien à faire à la main.

**Fichiers abîmés** : `fill` relit en entier (tous les CRC) quelques fichiers
à jour par passe (`--check-hours`, 4 par défaut, ≈ 10 Mo lus chacun), les
plus récents d'abord : un fichier dont un morceau s'est abîmé après son
écriture est refait (journal `derived_rebuild`) en quelques heures pour
60 jours d'heures. Un lecteur qui tombe sur un fichier abîmé le journalise
une fois (`derived_corrupt`) et lit l'heure depuis ses blocs en attendant.
`thp2-derived status /data/thp2 [--full]` : fichiers à jour, manquants,
périmés, abîmés (`--full` : chaque fichier lu en entier).

**Signaux de manipulation.** La même passe écrit ensuite
`derived/<heure>/signals.t2` pour chaque heure scellée dont l'heure suivante
est scellée aussi (`history_columns::signals`, docs/FUNCTIONS.md « Signaux
de manipulation ») : ≈ 21 Ko par heure, ≈ 31 Mo à 60 jours ; ≈ 2,4 s de CPU
par heure (l'heure relue une fois, gardée en mémoire pour ses voisines :
≈ 60 Mo par heure gardée, 4 au plus). Rien à créer ni à configurer : même
dossier, même service. Au premier démarrage, toutes les heures sont
écrites, 8 au plus par passe (`--signals-max-hours`) pour que les
colonnes des nouvelles heures ne prennent jamais de retard : ≈ 1 h de CPU
pour 60 jours, étalée sur ≈ 3 h avec `--loop 60`, priorité basse. Chaque
passe rouvre l'index (un index remplacé par `drop-wallet-tables` est vu)
et repart d'un dictionnaire d'adresses vide (mémoire bornée). Un
changement de `signals::RULES` les refait toutes. `signals-build` prend
le même verrou que `fill` (`derived/fill.lock`) : arrêter le service
avant. Journal : `signals` par heure écrite,
`signals_fill` par passe, `signals_error` (jamais fatal pour les colonnes).
`thp2-derived signals-status /data/thp2 [--verbose]` : à jour, à refaire,
en attente de l'heure suivante ; `signals-build /data/thp2 --hours NOM,…
[--force]`.

### Instantanés de tokens (`thp2-snapshots`)

Service `thp2-snapshots` du compose `rust` :
`nice -n 10 thp2-snapshots fill /data/thp2 --loop 60`. Il écrit, heure
scellée après heure scellée **dans l'ordre**, `derived/<heure>/snap.t2` (l'état
de chaque token à 1, 2, 5, 10, 30 min, 1 h, 1 h 30, 2 h puis toutes les 30 min,
et à la fin de chaque heure où il trade ; ≈ 0,4 Mo par heure mesuré, ≈ 1,7 Go
estimés à 60 jours) et `derived/snap-manifest.t2`, lus par
`ctx.data.tokenSnapshots` / `creatorHistory` (docs/FUNCTIONS.md). Mêmes
montages que `thp2-derived` (même sous-dossier `thp2/derived`, rien d'autre à
créer), `cpus: 1.0`, `mem_limit: 2g`, verrou `derived/snap.lock`. Une heure
attend son `order.t2` (au plus 3 h) et son `cols.t2` (au plus 20 min).

Mémoire : l'état des tokens actifs des 6 dernières heures (une position par
portefeuille et par token, ≈ 19 octets, et un dictionnaire des portefeuilles,
≈ 60 octets chacun, compacté dès qu'il dépasse 2 fois les portefeuilles
encore utilisés). Mesuré sur une vraie journée (24 h, `cols.t2` présents) :
≈ 0,2 Go en régime, 0,27 Go au plus haut (0,49 Go sans `cols.t2`). Estimé
pour 60 jours : les tokens qui vivent des semaines gardent leurs positions
(≈ 3 % des tokens tradent encore après 18 h, ≈ 900 traders chacun ; 6 000 à
10 000 anciens tokens actifs par tranche de 6 h) : 5 à 19 millions de
positions, soit 0,5 à 1,0 Go en régime et jusqu'à ≈ 1,3 Go au plus haut,
d'où 2g. Un token réveillé (après un redémarrage, ou inactif depuis 6 h) est
relu heure par heure, jamais tout son passé en mémoire.

CPU : ≈ 1,6 s d'un cœur par heure construite (médiane mesurée ; surtout les
tokens réveillés), ≈ 12 s pour la première heure après un redémarrage. Le
premier démarrage construit toute la période conservée (≈ 40 min d'un cœur
pour 60 jours).

Reconstructions : une heure dont le `order.t2` change de **contenu** (un
`order.t2` arrivé après les 3 h d'attente, ou réécrit autrement) et toutes
les heures suivantes sont reconstruites (l'état des tokens en dépend) ; un
`order.t2` réécrit à l'identique (autre fichier, même contenu) ne reconstruit
rien. Pendant la reconstruction, les lectures s'arrêtent avant cette heure
(`snapshotsUntilMs`, `complete: false`) : ≈ 1,6 s par heure à refaire, donc
quelques secondes pour une heure récente, jusqu'à ≈ 40 min pour une heure
vieille de 60 jours. `thp2-snapshots status /data/thp2` : heures construites
et octets.

**Pendant un rattrapage SQD** (`order-hours --source sqd`, une heure
réordonnée toutes les ≈ 5,5 min pendant des jours) : chaque heure réécrite
relance la reconstruction de toutes les suivantes, et les lectures restent
arrêtées à l'heure en cours de rattrapage (`complete: false`) pendant tout le
rattrapage. Arrêter `thp2-snapshots` avant le rattrapage et le relancer
après : une seule reconstruction (≈ 40 min pour 60 jours), pendant laquelle
les instantanés déjà écrits restent servis jusqu'à la première heure
réordonnée.

**Avant le premier déploiement qui contient ce service** : réinstaller
`scripts/coolify-service-status.sh` sur Contabo (sa liste « rust » inclut
`thp2-snapshots`), et recoller `deploy/rust.compose.yml` dans Coolify (la CI
ne le met pas à jour).

### Cotations SOL des quotes non-SOL (`thp2-quotes`)

Service `thp2-quotes` du compose `rust` : `nice -n 10 thp2-quotes /data/thp2`.
Il suit les `quoteMint` non-SOL actifs (lus dans les journaux live) et écrit
`quotes/<heure>/quotes.t2` (prix d'une unité de quote en SOL), lu par
`/internal/v1/quotes/{mint}`. Source : WebSocket DFlow (push), repli sur
Jupiter `/price/v3` (au plus 0,2 requête/s) quand DFlow se tait 10 s. Magasin
en lecture seule, seul le sous-dossier `thp2/quotes` en écriture,
`cpus: 0.5`, `mem_limit: 256m`.

| Variable | Défaut | Rôle |
|---|---|---|
| `DFLOW_WS_URL` | `wss://dev-quote-api.dflow.net` | WebSocket DFlow (mettre l'URL de prod) |
| `DFLOW_API_KEY` | vide | clé DFlow (secret) |
| `JUPITER_API_URL` | `https://api.jup.ag` | API Jupiter du repli |
| `JUPITER_API_KEY` | vide | clé Jupiter (secret, optionnelle) |
| `QUOTES_MIN_INTERVAL_MS` | 1000 | écart minimal entre deux cotations gardées d'un même mint |
| `QUOTES_MIN_BPS` | 15 | variation minimale (points de base) pour garder une cotation plus tôt |
| `QUOTES_TTL_SECS` | 3600 | un mint sans trade depuis ce délai n'est plus suivi |
| `QUOTES_RETENTION_DAYS` | 60 | heures de cotations gardées (au moins la rétention des trades) |

**Avant le premier déploiement qui contient ce service** : réinstaller
`scripts/coolify-service-status.sh` sur Contabo (sa liste « rust » inclut
`thp2-quotes`), et recoller `deploy/rust.compose.yml` dans Coolify.

### Burns SPL / Token-2022 (`thp2-burns`)

Service `thp2-burns` du compose `rust` : `nice -n 10 thp2-burns /data/thp2 --loop 60`.
Pour chaque heure scellée (la plus récente d'abord), une fois ses slots
finalisés, il lit les instructions `Burn` (0x08) et `BurnChecked` (0x0f) sur
SQD Portal `/finalized-stream`, ne garde que les mints de tokens du magasin et
écrit `burns/<heure>/burns.t2`, lu par `/internal/v1/tokens/{mint}/transfers`
et par `thp2-snapshots` (détenteurs). Une heure en échec est réessayée avec
un délai croissant (1 min à 1 h) sans bloquer les autres. Magasin en lecture
seule, seul le sous-dossier `thp2/burns` en écriture, `cpus: 0.5`,
`mem_limit: 256m`. `thp2-snapshots` attend le `burns.t2` d'une heure au plus
`--burns-wait-min` (20) ; arrivé plus tard, il reconstruit l'heure et les
suivantes.

| Variable | Défaut | Rôle |
|---|---|---|
| `BURNS_SQD_URL` | `https://portal.sqd.dev/datasets/solana-mainnet` | dataset SQD Portal |
| `BURNS_MIN_INTERVAL_MS` | 2000 | écart minimal entre deux requêtes SQD (usage poli du portail public) |

**Avant le premier déploiement qui contient ce service** :
réinstaller `scripts/coolify-service-status.sh` sur Contabo (sa liste « rust » inclut
`thp2-burns`), et recoller `deploy/rust.compose.yml` dans Coolify.

### Ordre des déploiements

**funrun avant rust**, à chaque déploiement qui change le format du magasin
(cette bascule : index version 1, `wallets.t2` version 3, événements de pool
dans la séquence de publication). Un funrun récent face à un magasin ancien
répond `history_unavailable` et sait lire les pages sans `scannedSeq` ; un
funrun ancien face au nouveau collecteur échoue sur ses fichiers (ou, pour les
abonnements, voit les numéros des événements de pool comme des trous). La CI
déploie donc funrun d'abord, et l'étape rust ne part pas si celle de funrun
échoue (`.github/workflows/ci.yml`, job `deploy`). Si
`COOLIFY_FUNRUN_UUID` n'est pas défini, le job `deploy` refuse de partir (rien
n'est déployé) : un déploiement de funrun à la main pendant que la CI déploie
rust juste après n'est pas possible à temps. Sans la variable, il faut soit la
poser, soit passer `DEPLOY_ENABLED=false`, déployer funrun à la main, puis
rust (`docs/RELEASE_GUIDE.md`, A9).

### Index version 2 (blocs et bougies séparés)

**Lecteurs d'abord** : funrun, puis `token-api`, puis `thp2-live`. Les
nouveaux lecteurs lisent les versions 1 et 2, et l'état intermédiaire. Au
démarrage, `thp2-live` passe l'index en version 2 par une transaction courte,
puis le matérialiseur déplace les lignes par petits lots entre deux
scellements, jusqu'au journal `{"token_rows_split":"done"}`. Un ancien lecteur
face à un index version 2 refuse de l'ouvrir (`unsupported THP2 index version
2`). Une connexion d'un ancien lecteur déjà ouverte échoue (`no such table:
token_days`) : elle ne renvoie jamais une partie des lignes. Pour faire
le déplacement à la main, collecteur en marche ou non :
`history2 split-token-rows /data/thp2`. Espace : environ un lot (quelques Mo)
plus son journal ; les pages libérées sont réutilisées. Retour arrière : pas
d'ancienne image face à un index version 2 (restaurer une sauvegarde
version 1).

### Index en WAL (`index/`)

L'index passe de `journal_mode=DELETE` à WAL : un scellement (vers hh:10)
n'attend plus les lecteurs, et aucun nouveau lecteur n'attend derrière lui
(avant : jusqu'à 60 s de verrou PENDING, la gateway coupait à 15 s, 503
`history_unavailable` pendant 45–60 s chaque heure). Disposition :
`index.sqlite` devient un lien symbolique vers
`index/index-<génération>.sqlite` ; le `-wal` et le `-shm` sont à côté, dans
`index/`, le seul dossier que les lecteurs écrivent (le `-shm`). Chaque
service rust qui lit l'index monte donc `thp2/index` en écriture par-dessus le
magasin en lecture seule (`deploy/rust.compose.yml` : thp2-order,
thp2-derived, thp2-snapshots, thp2-burns, token-api ; pas thp2-quotes, qui ne
lit pas l'index). Un lecteur sans ce montage échoue à l'ouverture
(`... the directory /data/thp2/index must be writable`). funrun et ses bacs à
sable lisent sans rien écrire (mode `-shm` en lecture seule de SQLite) : pas
de montage pour eux, exprès.

**Pourquoi l'ordre compte.** Les images rust et funrun d'avant ce changement
ouvrent et referment leur propre descripteur d'`index.sqlite` à chaque
requête (préchargement du B-tree) : sous Linux, fermer un descripteur d'un
fichier retire tous les verrous POSIX du processus sur ce fichier, ceux de
SQLite compris. En journal `DELETE` c'était déjà un défaut ; en WAL, un
écrivain qui se ferme en se croyant le dernier peut alors vider le `-wal`
qu'un tel lecteur lit encore (lectures en erreur, voire fausses). Aucun
lecteur ancien ne doit donc lire l'index une fois en WAL. Les nouvelles
images gardent ce descripteur ouvert (`index_file::handle`).

**Liste de bascule** (une fois, dans cet ordre) :
- [ ] Créer le dossier (Docker refuse un `subpath` absent ; `thp2-live` le
  crée aussi, mais trop tard pour les autres conteneurs) :
  `docker run --rm -u 10001:10001 -v 6u5xevgcihosduqswjogl2jl_thp2-data:/data alpine mkdir -p /data/thp2/index`,
  puis `ls -ld` : propriétaire 10001.
- [ ] Recoller `deploy/rust.compose.yml` dans Coolify (montage `thp2/index`
  en écriture dans thp2-order, thp2-derived, thp2-snapshots, thp2-burns,
  token-api ; rien dans thp2-quotes). `funrun.compose.yml` : un commentaire
  seulement (le recoller ou non, sans effet).
- [ ] **funrun d'abord** (comme toujours) et vérifier qu'il tourne sur la
  nouvelle image : son seccomp autorise `readlink`/`access`, sans quoi un bac
  à sable ne peut pas ouvrir l'index derrière le lien (un funrun ancien face
  à l'index déplacé répond `history_unavailable`).
- [ ] **Arrêter toute la ressource rust** (Coolify : *Stop*), pour qu'aucun
  ancien lecteur ne tourne quand `thp2-live` déplace l'index (un
  `docker compose up` recrée `thp2-live` en premier, les anciens lecteurs
  tournent encore pendant ce temps). Si on ne l'arrête pas : risque
  transitoire, limité à la fenêtre où un ancien lecteur lit le nouvel index
  et où un écrivain se ferme (redémarrage de `thp2-live`).
- [ ] Déployer rust. Au démarrage, `thp2-live` copie l'index dans `index/`
  (octet par octet, sous le verrou d'écriture du magasin
  `index/write.lock` pris en exclusif : quelques secondes par Go), passe la
  copie en WAL et pose le lien ; journal
  `{"index_migrated_to_wal": ..., "bytes": ..., "seconds": ...}`. La
  collecte reprend ensuite (le trou de réception du redémarrage est noté
  comme d'habitude). Pas de déplacement (journal
  `index_wal_migration_error`, réessayé au démarrage suivant) si un outil
  écrit l'index (`split-token-rows`, `fill-hour-bounds`, `build-wallet-days`,
  `drop-sigs`… : ils tiennent ce verrou en partagé), si
  `upgrade-hours`/`recurve-hours` tourne, ou si l'espace libre ne couvre pas
  une copie de l'index + 10 % + 256 Mio. Un outil lancé pendant le
  déplacement attend sa fin, puis écrit le nouveau fichier.
- [ ] Vérifier (ci-dessous).

**Vérifier** : `sh_ 'ls -l /data/thp2/index.sqlite /data/thp2/index/'` (le
lien, le fichier, son `-wal` et son `-shm`) ; dans les journaux de
`thp2-live`, `{"index_wal":{"frames":..,"checkpointed":..,"truncated":true,"wal_bytes":0,..}}`
après chaque passe qui a écrit ; plus de `503 history_unavailable` vers
hh:10. **Taille** : le WAL est vidé (`TRUNCATE`) après chaque passe quand
aucun lecteur ne lit dedans, et ramené à 64 Mio au plus quand il repart ; il
grossit seulement pendant un instantané long (replay) : les écritures du
moment. Attendu : 0 à quelques dizaines de Mo, avertissement
(`"warning"` dans `index_wal`) au-delà d'1 Gio. `-shm` : 32 Kio par 4096
pages du WAL (≈ 128 Kio pour 64 Mio).

**Retour arrière** : d'abord revenir à un fichier simple en journal
`DELETE`, **puis** seulement démarrer une image plus ancienne (elle ne doit
jamais lire l'index en WAL, voir plus haut). Toute la ressource rust arrêtée
(collecteur et lecteurs ; funrun aussi s'il revient à une image ancienne) :
`sh_ 'cd /data/thp2 && sqlite3 index.sqlite "PRAGMA journal_mode=DELETE" && cp -L index.sqlite index.sqlite.plain && mv index.sqlite.plain index.sqlite && rm -f index/*'`
(`sqlite3` en 10001 : `journal_mode=DELETE` vide le WAL dans le fichier ;
vérifier ensuite `sqlite3 -readonly index.sqlite "PRAGMA journal_mode"` →
`delete`). Les montages `thp2/index` peuvent rester. Une image actuelle
redéplacerait l'index à son démarrage.

**Sauvegarde** : copier `index.sqlite` *et* `index/` (le WAL peut contenir
les derniers commits tant qu'un lecteur reste ouvert), ou
`sqlite3 /data/thp2/index.sqlite ".backup /chemin/index.sqlite"`.

### Index des wallets par jour (`days/`)

`days/<AAAA-MM-JJ>/wallets.idx` dit, pour chaque wallet d'un jour UTC, les
heures où il a des entrées : une lecture de wallet saute les autres sans les
ouvrir (voir `docs/READ_PATH.md`, section 4). Facultatif : sans lui, ou s'il
n'est pas à jour, les lectures prennent le chemin heure par heure, avec le
même résultat.

- **Lecteurs d'abord**, comme pour l'index version 2 : funrun, `token-api`,
  puis `thp2-live`. Un ancien lecteur ignore `days/`.
- Construit par `thp2-live` (un fil à basse priorité, quand rien n'attend),
  un jour complet à la fois : 1,7 s de CPU et ~167 Mo lus par jour, ~0,8 Mo
  écrits. À la main : `docker exec <conteneur> history2 build-wallet-days
  /data/thp2` (sans `-u` : `days/` doit appartenir à l'utilisateur du
  collecteur, uid 10001). Coupé par `TOKEN_HISTORY_BUILD_WALLET_DAYS=off`
  (collecteur) ; lecture coupée par `TOKEN_HISTORY_WALLET_DAYS=off`.
- Époque : `index.sqlite` garde une valeur aléatoire (ligne
  `wallet_days_epoch` de `meta`) que chaque index recopie ; un index n'est
  cru que si les deux sont égales. Elle change quand un écrivain n'a pas pu
  retirer un index (droits, disque en lecture seule) : tous les index sont
  alors ignorés et refaits. Au premier démarrage de cette version, la ligne
  est créée : un index construit par une version de test antérieure est
  refait une fois (1,7 s de CPU par jour présent).
- **Après avoir restauré `index.sqlite` depuis une sauvegarde** (seul ou
  avec le magasin), **supprimer `days/`** avant de relancer le collecteur
  (`rm -rf /data/thp2/days`, collecteur arrêté). Un index resté là a pu être
  construit, avant la sauvegarde, depuis des fichiers qui ont changé depuis ;
  avec l'époque de la sauvegarde, il serait cru à nouveau. Le collecteur
  refait les jours (un par moment de calme) ; en attendant, les lectures
  prennent le chemin heure par heure. Ne jamais copier un `days/` d'un
  magasin à un autre.

### Bornes des lignes des heures (replays)

Colonnes ajoutées à `hours` : `ts_min`, `ts_max`, `norm_skips`
(docs/DESIGN.md, *Bornes des lignes d'une heure*). Elles laissent token-api
ignorer une heure voisine d'une fenêtre de replay qui n'a aucune ligne dans
la fenêtre : une fenêtre d'une heure de tous les tokens prépare 1 heure au
lieu de 3 (2 quand l'heure suivante a des lignes de la fenêtre).

**Ordre : indifférent.** Aucune version d'index nouvelle (le découpage
version 2 en cours continue tel quel).

- Nouveau `token-api` face à un ancien collecteur (colonnes absentes, ou
  NULL) : lit toutes les voisines, comme avant.
- Nouveau `thp2-live` : au démarrage `migrate_index` ajoute les colonnes
  (une transaction courte, `ALTER TABLE ADD COLUMN`, NULL) ; chaque heure
  scellée ensuite les porte ; le matérialiseur remplit en fond celles qui ne
  les ont pas (thread de priorité basse, CPU et I/O, lancé quand il n'y a
  rien à sceller, une transaction courte par heure suivie d'une pause comme
  le découpage des lignes de token). Journal :
  `{"hour_bounds_filled":N,...}`, erreurs `hour_bounds_error`.
- Ancien `token-api` : ne lit pas ces colonnes.
- Ancien `thp2-live` après un nouveau (retour arrière) : il insère ses lignes
  `hours` sans ces colonnes, donc NULL : une heure qu'il scelle ou rescelle
  n'a pas de bornes (lue comme avant), jamais des bornes périmées. Ses
  recompressions et découpes gardent les bornes (mêmes lignes). Seule
  différence : sa relocalisation d'un fichier de blocs (incident au
  démarrage) ne les remet pas à NULL. Au retour du nouveau binaire, le fil de
  fond remplit les heures NULL. Les colonnes restent, sans effet sur un
  ancien binaire (`drop-wallet-tables` les copie telles quelles).

Coût du remplissage (24 h réelles, 1 worker, priorité basse, machine
chargée) : 475 à 1 035 s pour 24 heures (≈ 20 à 43 s par heure, surtout le
décodage des blocs) ; transaction d'écriture médiane 4 ms, 90 % sous 26 ms,
la plus longue 0,2 s (3,4 s une fois, pendant des compilations qui
saturaient le disque). Les heures scellées par le nouveau collecteur ne
coûtent rien de plus à remplir : le calcul se fait pendant le scellement
(≈ 1,5 s de CPU sur une heure d'environ 1 M de lignes, ≈ 0,7 % d'un
scellement).

À la main, collecteur en marche ou non :
`history2 fill-hour-bounds /data/thp2 [--workers N] [--max-hours N]`
(résumé JSON : heures écrites, changées pendant la lecture, sans bornes,
plus longue transaction). Une heure modifiée pendant sa lecture (rescellée,
recompressée, fichier réécrit) n'est pas écrite : elle sera reprise.

Interrupteurs :

| Variable | Où | Effet |
| --- | --- | --- |
| `TOKEN_API_REPLAY_HOUR_BOUNDS=0` | token-api | lit toutes les voisines, sans regarder les bornes |
| `HISTORY2_FILL_HOUR_BOUNDS=0` | thp2-live (hérité par le matérialiseur) | pas de remplissage en fond (les scellements écrivent toujours les bornes) |

### Opérations de liquidité qui ne sont plus des rejets

Les opérations `add` et `remove` (dépôts et retraits de liquidité PumpSwap,
gardés comme événements de pool, lus avec `withEvents`) étaient comptées
comme opérations rejetées (`normalizationSkipped`, `skipped`) : toute heure
où un token en avait une le marquait incomplet. Elles ne le sont plus, ni
`migrate` et `createPool` (`ops::pool_event_op`, une seule règle pour tous
les chemins). Une opération d'action inconnue reste rejetée. Les comptes
déjà stockés sont refaits ainsi, **rien à faire à la main** :

- **`hours.norm_skips`** (index) : au démarrage du nouveau `thp2-live`,
  `migrate_index` remet à NULL, une fois (clé `meta.norm_skips_rules` = 2),
  les heures dont le compte est > 0 (un 0 reste juste : la règle rejette
  moins) ; `ts_min`/`ts_max` sont gardés. Une seule `UPDATE` courte (≈ 1 440
  lignes pour 60 jours). Le fil de fond du collecteur (`BoundsFill`) les
  recompte, les plus récentes d'abord, en relisant tous les blocs de chaque
  heure : ≈ 20 à 43 s par heure mesurées sur la machine de test chargée
  (1 worker, priorité basse), soit **≈ 8 à 17 h pour 60 jours**, ≈ 2 Go de
  blocs lus par jour d'heures (≈ 120 Go en tout). Plus vite à la main,
  collecteur en marche : `history2 fill-hour-bounds /data/thp2 --workers 4`.
  Pendant ce temps, un replay lit les heures voisines encore NULL (comme une
  heure jamais remplie) : plus lent, **résultat juste**.
- **`derived/*/cols.t2`** : `derived::RULES` passe à 4, tous les fichiers
  sont périmés et `thp2-derived` les refait, les plus récents d'abord
  (≈ 45 min de CPU par 30 jours, ≈ 1 h 30 pour 60 jours, ≈ 120 Go de blocs
  lus). En attendant, chaque heure se lit depuis ses blocs : **même
  résultat, lectures froides plus lentes** (`ctx.compute`, `ctx.data`).
- **`derived/*/signals.t2`** : liés à `derived::RULES`, refaits aussi, 8 par
  passe (≈ 1 h de CPU pour 60 jours, étalée sur ≈ 3 h).
- **`derived/*/snap.t2`** (`thp2-snapshots`) : liés à `derived::RULES`
  (leur champ `skipped` change), tous refaits dans l'ordre depuis la plus
  vieille heure (≈ 40 min d'un cœur pour 60 jours, plus si les `cols.t2` ne
  sont pas encore refaits). **Pendant ce temps `tokenSnapshots` /
  `creatorHistory` répondent `complete: false`** (lectures arrêtées avant la
  première heure à refaire), comme à un premier démarrage.
- Non concernés : les courbes de l'index et `summary.t2` (`Curves` ignorait
  déjà ces opérations), `wallets.t2` (côté portefeuille, seuls les
  achats/ventes étaient comptés), les segments ouverts de
  `funrun-live-index` (recalculés).

Signaux de prix : une ligne `add`/`remove` reçue en direct ne remet plus à
zéro les signaux de prix de son token (avant : `invalidate_row`, motif
`source_gap`). Choix assumé : un dépôt ou un retrait proportionnel ne change
pas le prix du pool et aucun trade n'est perdu (≈ 130 remises à zéro inutiles
de moins par heure).

Ordre : arrêter l'ancien `thp2-live` avant de démarrer le nouveau, et ne
lancer **aucune** commande `history2` du nouveau binaire (ex.
`fill-hour-bounds`) tant que l'ancien collecteur tourne : il recompterait les
heures remises à NULL avec l'ancienne règle, que la clé `meta` empêche ensuite
de refaire (heures marquées incomplètes à tort jusqu'au `DELETE` ci-dessous).
Vérifier que `HISTORY2_FILL_HOUR_BOUNDS` n'est pas à `0`, sinon les heures
remises à NULL ne sont jamais recomptées.

Retour arrière : un ancien binaire recompte les heures NULL avec l'ancienne
règle, et la clé `meta` empêche le nouveau de les refaire. Après un retour
arrière puis un nouveau déploiement :
`sqlite3 /data/thp2/index.sqlite "DELETE FROM meta WHERE key='norm_skips_rules'"`
(collecteur arrêté) pour relancer la remise à NULL. Les fichiers dérivés se
refont seuls (règles dans leur pied).

### Liquidité au nouveau format du fournisseur (`changeLiquidity`)

PumpAPI remplace les lignes de liquidité `add` / `remove` (montants
`tokenAmount` / `quoteAmount` positifs) par **`changeLiquidity`** :
`tokenChange` / `quoteChange` signés (positif = ajout, négatif = retrait),
sur la ligne et dans `breakdown`. Les anciennes lignes s'arrêtent le
**1er décembre 2026**. Mesuré sur le flux public le 25 novembre : le flux
envoie **déjà les deux**, sans option d'abonnement (même URL
`wss://stream.pumpapi.io/`, rien à configurer) : pour chaque transaction, la
ligne `changeLiquidity`, puis aussitôt la vieille ligne (même signature, même
pool, mêmes réserves, montants égaux au signe près, champ `serviceMessage`).
Les archives horaires (`replay.pumpapi.io`) étaient encore à l'ancien format
seul. Toutes les lignes live portent aussi `txIndex` et `recentBlockhash`.

Ce que fait cette version :

- **Lecture** (une règle, `market_flags::liquidity_kind`) : une ligne
  `changeLiquidity` est un événement `add` ou `remove` selon le signe de sa
  première opération (côté token ; côté quote si le token vaut 0 ; `add` si
  les deux valent 0), montants en valeur absolue. Les noms publics restent
  `add` / `remove` (`withEvents`, publication live, déclencheurs
  `poolEvent` de funrun, `order.t2`) : rien ne change pour les utilisateurs.
  Un dépôt d'un seul côté donne un montant 0 de l'autre côté, comme avant.
  Signes mélangés (un côté +, l'autre −) : vus seulement sur Meteora DLMM, pas
  sur les pools indexés ; le signe du token décide.
- **Les vieilles copies** : une ligne `add` / `remove` avec `serviceMessage`
  n'est plus un événement ni un rejet (`ops::liquidity_twin`) : les heures
  déjà stockées avec les deux lignes ne comptent l'événement qu'une fois. Le
  collecteur live jette ces copies (aussi celles sans `serviceMessage` qui
  suivent leur ligne `changeLiquidity`), l'import d'archive celles marquées.
  Compteur `liquidity_copies` dans le journal du collecteur (toutes les
  60 s).
- **`recentBlockhash` n'est plus gardé** (aucune fonction ne s'en sert) :
  mesuré sur 57 410 lignes live, **+11,6 octets par ligne stockée (+16 %)**.
  `txIndex` est gardé (+1,5 octet par ligne, +2 %).

**Avant cette version, en prod**, depuis que le fournisseur envoie les deux
formats : chaque opération `changeLiquidity` comptait comme **rejet**
(heure du token marquée incomplète) et l'événement venait de la vieille
copie. Les comptes stockés sont refaits comme pour les règles 2, **rien à faire
à la main** :

- **`hours.norm_skips`** : `meta.norm_skips_rules` passe à **3** ; au
  démarrage du nouveau `thp2-live`, les heures dont le compte est > 0 sont
  remises à NULL puis recomptées par le fil de fond (mêmes coûts que la
  règle 2 ci-dessus : ≈ 8 à 17 h pour 60 jours ; plus vite à la main :
  `history2 fill-hour-bounds /data/thp2 --workers 4`).
- **`derived/*/cols.t2`, `signals.t2`, `snap.t2`** : `derived::RULES` passe à
  **5** : tous refaits par leurs services (mêmes coûts que pour la règle 4 ;
  `tokenSnapshots` / `creatorHistory` répondent `complete: false` pendant la
  reconstruction de `snap.t2`). Si la règle 4 (PR 59) n'est pas encore
  déployée, une seule reconstruction pour les deux.
- **`wallets.t2`** : pas à refaire. Il ne copie que les lignes d'achat/vente
  et de création d'un portefeuille ; une lecture portefeuille ne rend comme
  événements que les créations. `KEEP` gagne `serviceMessage`, `tokenChange`,
  `quoteChange` pour les lignes à venir.
- **`order.t2`** (ordre on-chain) : non refait. Dans les heures déjà
  ordonnées, l'événement `changeLiquidity` d'une transaction a l'ordre
  « inconnu » (c'est la copie qui avait été appariée) ; les heures ordonnées
  après le déploiement l'ont.

Ordre : comme pour la règle 2 (arrêter l'ancien `thp2-live` avant de démarrer
le nouveau ; aucune commande `history2` du nouveau binaire avant). Pas de
changement de compose Coolify ni de variable. À déployer **avant le
1er décembre** : après, l'ancien binaire rejetterait toutes les opérations de
liquidité et ne verrait plus aucun événement `add` / `remove`.

Retour arrière : comme pour la règle 2 (`DELETE FROM meta WHERE
key='norm_skips_rules'` avant de redéployer). Un ancien binaire relit les
heures écrites par celui-ci sans erreur (champs en plus ignorés), mais ces
heures n'ont plus les vieilles copies `add` / `remove` : il n'y voit **aucun**
événement de liquidité et compte toutes leurs opérations `changeLiquidity`
comme rejets (heures incomplètes) jusqu'au redéploiement.

Identifiants d'événements : l'id d'un événement vient de `heure:ligne`. Dans
les heures écrites pendant le double envoi (lignes `changeLiquidity` et
copies), l'événement passe de la ligne de la copie à celle de
`changeLiquidity` (la ligne d'avant) : son id et sa position changent de 1.
funrun suit les événements par `publishSeq`, pas par id ; un client qui
aurait gardé un id de ces heures ne le retrouve plus.

Sens d'un changement : lu sur la première opération `changeLiquidity` de la
ligne (`ops::event_op`, `Row::event`), pas sur la première opération tout
court, pour qu'un trade listé avant dans le même `breakdown` ne fasse pas lire
un retrait comme un dépôt.

### Montants réels : une seule règle (`derived::RULES` 6)

Le 2026-11-21 à 14:44:57 UTC, PumpAPI est passé d'un coup aux montants
**réels** : chaque `quoteAmount` est ce que le trader a vraiment payé ou reçu,
frais compris (et `tokenAmount` d'un achat sur pool PumpSwap inversé, net des
frais en tokens). Les archives plus anciennes n'ont pas été réécrites. Depuis,
en prod, les contrôles signalaient des ruptures à tort (`quoteChainBreak` sur
91–93 % des trades de la courbe, 46 % des ventes PumpSwap ; `chainBreak` sur
100 % des achats des pools inversés).

Ce que fait cette version (`token_history::serve::amounts`) :

- **Une seule règle partout** : les lignes envoyées avant 14:44:57.3 UTC sont
  converties **à la lecture** (HTTP, `ctx.data`, colonnes pré-décodées à leur
  écriture, courbes de l'index). Les blocs stockés ne changent pas : la
  conversion ne dépend que de la ligne et de son horodatage. Les heures qui
  peuvent tenir de telles lignes (jusqu'au 2026-11-21 15 h compris) sont lues
  avec leurs champs de marché (taux de frais, réserves) même sans
  `withMarket` : ≈ +7 % de CPU mesuré sur ces heures, pour **toute lecture
  depuis les blocs** (aujourd'hui presque toutes les heures stockées sont
  d'avant le changement), jusqu'à leur sortie de la rétention vers le
  2027-01-20 ; les colonnes pré-décodées ne paient rien, aucune heure récente
  ne lit plus. La conversion ne dépend que de l'horodatage : une archive
  ancienne que le fournisseur réécrirait un jour à la nouvelle règle serait
  convertie deux fois (il dit ne pas les réécrire ; à revérifier avant tout
  ré-import d'heures anciennes).
  `order.t2` garde les montants du fournisseur (appariement aux événements de
  chaîne).
- **Contrôles de chaîne** sur les montants réels : chaque trade est lu au
  montant réel et au montant avant frais. Mesuré sur 167 398 lignes réelles
  (14 h 30 – 15 h 10 le 21) : ≤ 0,01 % de ruptures sur la courbe et les pools
  normaux, 0,13–0,57 % sur les pools inversés, comme avant le changement. Les
  lignes à plusieurs opérations des pools inversés envoyées depuis le
  changement (et la ligne suivante du pool) sont `chainUnchecked`.

**À faire au déploiement** (après le déploiement Rust normal, collecteur
compris) :

1. **Colonnes pré-décodées** : `derived::RULES` passe à **6** : `cols.t2`,
   `signals.t2` et `snap.t2` de toutes les heures sont refaits par
   `thp2-derived` et `thp2-snapshots`, les plus récents d'abord (mêmes coûts
   que pour les règles 4 et 5 : ≈ 45 min de CPU pour 30 jours, ≈ 1 h 30 pour
   60, plus ≈ 1 h pour les signaux ; à basse priorité). **Pendant la
   reconstruction**, une heure sans fichier à jour se lit depuis ses blocs
   (même résultat, lecture froide plus lente : jamais d'erreur), et
   `tokenSnapshots` / `creatorHistory` répondent `complete: false` tant que
   `snap.t2` n'est pas refait. Si la règle 5 (`changeLiquidity`) n'est pas
   encore déployée, une seule reconstruction pour les deux.
2. **Courbes de l'index** (`volumeSearch`, `tokenTotals`, `summary.t2`) :
   elles ont été calculées au scellement avec les anciens montants. Une
   commande, collecteur et API en marche :
   `run history2 recurve-hours /data/thp2`. Elle relit les blocs des heures
   jusqu'au 2026-11-21 15 h, un jour à la fois, réécrit les courbes qui
   changent (une transaction courte par jour) puis efface les `summary.t2`
   de ces heures, que `thp2-derived` réécrit. Verrou de `upgrade-hours`,
   priorité basse. **Durée estimée : ≈ 10 s de CPU par heure** (mesuré : la
   courbe d'une ligne + sa conversion ≈ 4,4 µs, plus la lecture des blocs),
   **≈ 3 à 4 h pour ≈ 1 200 heures**. Journal final :
   `token_rows_updated`, `summaries_removed`. Relancer est sans effet
   (`token_rows_updated: 0`). Un jour rescellé pendant la passe est sauté
   (`recurve_skipped_day`) : relancer. Avant la fin de la passe,
   `volumeSearch` / `tokenTotals` des heures pas encore faites donnent les
   anciens montants. `history2 verify` d'une heure ancienne n'est juste
   qu'après cette passe.
3. **funrun** : rien à faire (il lit les mêmes colonnes).

Erreur résiduelle de la conversion (docs/FUNCTIONS.md « Montants : une seule
règle ») : courbe exacte pour 99 % des trades, ventes PumpSwap à ±2 lamports,
achats PumpSwap faux des frais du pool quand l'instruction devinée depuis les
réserves est fausse (< 0,5 point de base pour 90 % des achats).

Retour arrière : redéployer l'image précédente ; les fichiers dérivés de la
règle 6 sont vus périmés et refaits (règle 5). Les courbes de l'index
réécrites restent converties (l'ancien binaire les lit sans erreur) ; pour
revenir aux anciennes, il faudrait resceller les heures.

### Noms des tokens (`tokens.t2`)

Depuis cette version, `name`, `symbol` et `uri` restent dans le journal de
l'heure ouverte (≈ +8 % de journal : +18 Mo par heure mesurés, quelques
heures de journaux gardées) et le scellement les range dans
`hours/<heure>/tokens.t2` (≈ 540 Ko par heure : ≈ 0,4 Go à 30 jours,
0,8 Go à 60). Live, import d'archives et réparations passent tous par le
scellement ; `upgrade-hours` ne touche pas ce fichier (il ne dépend pas de la
découpe des blocs) ; la rétention le supprime avec son heure.

**Les heures déjà en prod n'ont pas les noms** (ils étaient jetés à
l'import). Pour les retrouver sans rien réécrire d'autre, après le
déploiement : `run names-from-archives /data/thp2` (les heures les plus
récentes d'abord ; `--hours`, `--max-hours`, `--force`). Elle télécharge
l'archive PumpAPI de chaque heure (≈ 600 Mo, supprimée aussitôt, dans
`tmp/names/`), en tire les noms et écrit le seul `tokens.t2` : moins de 2 min de calcul
par heure mesurées ici, plus le téléchargement, ≈ 720 heures et ≈ 430 Go téléchargés pour 30 jours. Une
heure sans archive publiée est sautée. Sans cette commande, les noms
n'apparaissent qu'au fil des nouvelles heures (un token qui trade encore les
retrouve dès sa prochaine heure scellée).

### Heures construites depuis les archives PumpAPI

En prod, 637 heures viennent des archives `replay.pumpapi.io` (du 11 octobre
au 5 novembre, puis les heures réparées ; `source-report.json` de l'heure :
`"source": "https://replay.pumpapi.io/…"`). **Aucune reconstruction n'est
nécessaire** : l'import des archives et le direct passent par la même
projection (filtre `pump`/`pump-amm`, `OMIT_V2`) et le même scellement, donc
mêmes lignes (événements de pool et distributions de frais compris) et mêmes
champs dans les blocs. L'étape 2 (`upgrade-hours`) leur construit leur
`wallets.t2` version 3 comme aux autres heures. Mesuré le 10 novembre sur
l'heure d'archive 2026-11-06 22 h comparée aux heures directes de 21 h et
23 h, lues avec `with_events` : réserves, réserves virtuelles, frais,
signataire, priority fee, `creatorFeeAddress`, cashback, mayhem et les cinq
sortes d'événements ont la même couverture (à la variation d'une heure à
l'autre près). Test : `an_archive_hour_keeps_the_market_fields_and_events_of_the_live_path`.

Différences qui viennent des fichiers du fournisseur, qu'une reconstruction
ne changerait pas :

- avant le **29 octobre entre 18 h et 21 h UTC**, les archives n'ont ni
  `solRouteFeeRate`, ni `priceSol`, ni `priceUsd`, ni `quotePriceUsd` :
  `route_fee_bps`, `price_sol`, `price_usd` sont `NaN` sur ces heures (le
  `price` brut et les autres champs de marché sont là) ;
- une archive n'a pas d'heure de réception du collecteur (`_receivedMs`) :
  `received_ms` est `NaN`. Le fournisseur donne `localTimestamp` (sa propre
  réception), gardé dans les blocs mais lu par personne.

`history2 order-hours` ordonne ces heures sans signature (`sigs.bin` est
supprimé après 2 h) : mesuré sur 2026-11-06 22 h, 99,76 % des lignes jointes
(975 932 sur 978 233 ; 2 296 sans clé : distributions de frais `creator`
sans mint, que cette branche joint maintenant à leur événement on-chain), 99,9995 % des opérations achat/vente, 5 lignes sans
correspondance, **5 min 33 par heure** (≈ 1 Go lu en flux depuis
SQD, rien d'écrit à part `order.t2`, 1,2 Mo). Avec la rétention de 30 jours,
le rattrapage complet couvrirait ~720 heures : ≈ 2,5 à 3 jours d'une seule
commande `order-hours --source sqd` (`--fetchers 3`). Ce n'est plus fait à la
bascule (mode finalité par défaut, ≈ 10 à 12 h en fond pour 30 jours).

### Sauvegarde et restauration

Il n’y a plus de sauvegarde propre à `token-api`. Sauvegarder le magasin THP2
complet, **collecteur arrêté**, pour obtenir un ensemble cohérent :
`index.sqlite` (un lien) avec `index/` (l'index, son `-wal` : § « Index en
WAL »), `addrs.bin`, `report.json`, `hours/`, `live/` et ses marqueurs.
Ne pas copier uniquement l’index pendant une réparation ou une purge.
Restaurer cet ensemble collecteur et API arrêtés, puis reprendre le collecteur
avant l’API. `history2 verify MAGASIN` contrôle le magasin restauré.
Après toute restauration d’`index.sqlite`, supprimer `days/` (index des
wallets par jour, refaits par le collecteur ; voir plus haut).

La publication et les cumuls live résident en mémoire. Un redémarrage ou une
restauration les perd ; Phoenix se recale à la nouvelle tête sans replay et
les anciennes garanties de cumul live deviennent incomplètes. Les historiques
scellés restent accessibles, même sans signatures. Voir les limites exactes
[dans le contrat](CONTRACT.md#publication-et-signaux).

## Mises à jour et disponibilité

Une mise à jour du compose Rust redémarre `thp2-live` : la coupure est enregistrée comme trou et réparée par l'archive de l'heure.
SIGTERM draine HTTP puis termine l’API, sans checkpoint ni mutation du magasin.
Les clients Phoenix reconnectent et recréent leurs abonnements. Un changement
de contrat nécessite la mise à jour coordonnée des deux services.

`/health/live` vérifie le processus HTTP. `/health/ready` exige un magasin
lisible, `live/last_rx` récent de 30 secondes, une publication fraîche sans
exception, et l’absence de drainage. Le healthcheck Docker utilise la liveness.
Une panne du lecteur n’arrête pas le collecteur ; un collecteur arrêté rend
la readiness fausse mais les heures scellées restent consultables.

Les requêtes utilisent de courts instantanés SQLite en lecture seule. L'index
THP2 est en WAL (§ « Index en WAL ») : une lecture ne retarde pas le commit
du collecteur ; les limites de travail empêchent les parcours historiques illimités. Un bloc
individuel peut néanmoins dépasser le budget temporel avant le contrôle suivant.
Le comportement sous charge sur Contabo n’a pas été mesuré dans cette PR.

Une coupure de collecte reste dans `gaps`. La réparation par archive peut
modifier l’ordre fournisseur et invalider un curseur historique. La gateway
signale une perte du tampon live par `status: unavailable` puis se recale ;
les événements et signaux manqués ne sont pas rejoués.

## Compteurs du gateway

Le gateway synchronise ses compteurs cumulatifs sur disque avant de confirmer
une consommation. Le fichier `/data/usage.dets` contient aussi son identifiant
de session ; conserver les deux ensemble lors d'un redéploiement. Les rapports
répétés d'une même session ne s'ajoutent pas plusieurs fois dans Convex.

Convex accepte le jour UTC courant et les 30 jours précédents. Le nettoyage
supprime au plus 500 enregistrements de déduplication expirés toutes les cinq
minutes et conserve les agrégats journaliers. Les compteurs locaux acquittés
restent disponibles jusqu'à la fermeture de cette fenêtre, pour les
incrémentations tardives. Les compteurs non acquittés ne sont pas effacés.

Un rapport plus ancien reçoit HTTP 410. Le gateway journalise les jours
concernés et conserve leurs compteurs sur disque ; il poursuit les autres
rapports. Examiner et rapprocher ces compteurs des agrégats existants avant
toute suppression du stockage. Les renvoyer avec une nouvelle session
risquerait de compter à nouveau un rapport déjà appliqué avant une panne.
