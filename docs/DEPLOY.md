# Déploiement, mise à jour et reprise

Cette modification n’a pas été déployée. Le collecteur THP2 tourne déjà sur
Contabo hors Docker. Ce document décrit la bascule de token-api ; les capacités de
l'instance Coolify (compose multi-services, volumes nommés, `stop_grace_period`,
healthchecks, webhooks, proxy WebSocket) **doivent être vérifiées avant configuration**.

## Topologie

| VPS | Services | Exposition |
| --- | --- | --- |
| Contabo | compose **rust** (`thp2-live` + `token-api`, conteneurs) et application **gateway** | seul `gateway` via le proxy HTTPS/WSS de Coolify |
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
  enchaînés. Les compteurs sont durables sur disque ; les quotas sont appliqués
  localement en temps réel. Le dashboard affiche l'usage avec jusqu'à 1 h de
  retard.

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
| `GATEWAY_SYNC_SECRET` | gateway **et** Convex (`npx convex env set`) | synchro clés/usage ; sert aussi, dans l'autre sens, à la page admin « Fonctions » (Convex → gateway `/internal/funrun/snapshot`) |
| `GATEWAY_URL` | Convex (`npx convex env set`) | URL publique de la gateway (`https://api.…`, sans `/` final) ; seule la page admin « Fonctions » s'en sert. Absente : la page affiche « Convex n'est pas configuré » |
| `CONVEX_SITE_URL` | gateway | `https://<deployment>.convex.site` |
| `GATEWAY_JWT_PRIVATE_KEY` | gateway | clé RSA PEM signant les JWT de la gateway (active l'abonnement aux clés) |
| `GATEWAY_JWKS` | Convex | clé publique correspondante (data URI, `mix gateway.jwks`) |
| `CONVEX_URL` | gateway (optionnel) | `https://<deployment>.convex.cloud` ; déduit de `CONVEX_SITE_URL` par défaut |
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
   - vérification du compose Rust : secret d'environnement `COOLIFY_SERVICE_VERIFY_KEY`,
     variables `COOLIFY_SERVICE_SSH_TARGET` (`zyrk@5.189.173.137`) et
     `COOLIFY_SERVICE_SSH_KNOWN_HOSTS` (clé d'hôte vérifiée). Installer
     `scripts/coolify-service-status.sh` sur Contabo sous
     `/usr/local/bin/zyrk-deploy-status`, propriétaire root, mode 755. Autoriser
     la clé publique dédiée dans `~zyrk/.ssh/authorized_keys` avec le préfixe
     `restrict,command="/usr/local/bin/zyrk-deploy-status"`. Cette clé ne peut
     exécuter que la lecture des versions et états des deux conteneurs Rust.
     Elle ne permet ni shell, ni tunnel, ni lecture des variables d'environnement.
   - Au niveau du dépôt, définir le secret `CONVEX_DEV_DEPLOY_KEY` : le job
     dashboard ne dépend pas de l'environnement `production`.

À chaque push sur `main` : tests des services modifiés → images `:<sha>` →
`scripts/coolify-deploy.sh` met le tag (`docker_registry_image_tag` pour une
application, variable `RUST_SHA` pour le service) puis appelle `/api/v1/deploy`
dans l'ordre Rust → gateway → dashboard. Pour les applications, le script attend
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

## Fonctions hébergées : funrun v2 (bascule)

funrun (`crates/funrun` + `crates/funrun-sandbox`) remplace l'ancien runtime
des fonctions. C'est une ressource Coolify **séparée**, sur Contabo, à côté de
la ressource « rust » dont elle lit le volume THP2 en lecture seule. Elle n'a
pas de port public : seule la gateway l'appelle. L'image
`ghcr.io/<owner>/token-history-funrun:<sha>` est construite par la CI au push
sur `main` ; tant que la variable GitHub `COOLIFY_FUNRUN_UUID` est vide, la CI
ne la déploie pas.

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
   | `FUNRUN_SANDBOX_IDLE_MS` (300000) | arrêt d'un processus de compte inactif |
   | `FUNRUN_ACCOUNT_PARALLEL` (8) | exécutions en même temps pour un compte (2 à 64) |
   | `FUNRUN_ACCOUNT_QUEUED` (1000) | exécutions en file pour un compte |
   | `FUNRUN_WORKFLOW_CPU_MS` (60000) | CPU total d'un workflow, enfants compris |
   | `FUNRUN_WORKFLOW_READ_MS` (180000) | temps de lecture d'historique d'un workflow (CPU passé à servir les lectures), enfants compris |
   | `FUNRUN_WORKFLOW_READ_MB` (1024) | volume d'historique lu par un workflow, enfants compris |
   | `FUNRUN_EXEC_CPU_MS` (10000) | CPU d'une exécution, lectures d'historique non comprises |
   | `FUNRUN_EXEC_READ_MS` (30000) | temps de lecture d'historique d'une exécution |
   | `FUNRUN_EXEC_WALL_MS` (60000) | durée d'une exécution (≥ CPU) |
   | `FUNRUN_EXEC_HEAP_MB` (256) | mémoire JavaScript d'une exécution |
   | `FUNRUN_EXEC_STORAGE_MB` (1024) | stockage utilisateur lu + écrit par une exécution |
   | `FUNRUN_STORAGE_DIR` (`/data/funrun/storage`) | stockage utilisateur (`ctx.storage`) ; vide : désactivé |
   | `FUNRUN_STORAGE_SHORT_QUOTA_MB` (1024), `FUNRUN_STORAGE_SHORT_TTL_HOURS` (24) | espace `short` d'un compte et durée de vie après la dernière écriture |
   | `FUNRUN_STORAGE_LONG_QUOTA_MB` (500), `FUNRUN_STORAGE_LONG_TTL_HOURS` (168) | espace `long` |
   | `FUNRUN_STORAGE_DURABLE_MB` (50) | espace `durable` d'un compte (n'expire jamais) |
   | `FUNRUN_STORAGE_MAX_OBJECTS` (100000) | objets par espace et par compte (borne l'index et les inodes) |
   | `FUNRUN_STORAGE_MIN_OBJECT_BYTES` (4096) | quota minimal compté par objet, plus sa clé et ses métadonnées |
   | `FUNRUN_STORAGE_MAX_OBJECT_MB` (64) | plus gros objet stocké |
   | `FUNRUN_STORAGE_DISK_CAP_GB` (100), `FUNRUN_STORAGE_MIN_FREE_GB` (10) | plafond de tout le stockage utilisateur, et place libre minimale du volume : au-delà, les écritures échouent (`storage_full`) |
   | `FUNRUN_MEM_LIMIT` (6g), `FUNRUN_CPUS` (4) | mémoire et cœurs du conteneur |

   Garder `FUNRUN_MEM_LIMIT` ≥ `FUNRUN_MAX_SANDBOXES` × `FUNRUN_SANDBOX_RSS_BYTES`
   + 0,5 Go. Une valeur incohérente arrête funrun au démarrage (journal `fatal`).

   Le volume de données `funrun-data` (base SQLite `/data/funrun/funrun.sqlite`)
   est créé par le compose ; rien à préparer. `FUNRUN_VERSION` (affichée sur
   la page admin) est posée par le compose à partir de `FUNRUN_SHA` : rien à
   régler. **Jamais**
   `FUNRUN_ALLOW_WEAK_ISOLATION=1` en production.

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
   (100 GiB par défaut) et la place libre minimale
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
6. **Merger la PR.** La CI construit et déploie funrun (après rust, gateway et
   dashboard). Au démarrage, funrun lance `funrun-sandbox --probe` avec un vrai
   utilisateur de sandbox ; **si l'isolation est incomplète, le service
   s'arrête** (journal `fatal`, conteneur jamais sain, déploiement CI en
   échec). Dans les journaux d'un démarrage réussi : `sandbox_users`,
   `memory_cap mode=cgroup`, `sandbox_probe` puis `listening 0.0.0.0:8790`.
   Les étapes de déploiement s'enchaînent : **si rust, la gateway ou le
   dashboard échoue, funrun n'est pas déployé**. Dans ce cas, corriger puis
   relancer le job `deploy` (*Re-run failed jobs*), ou déployer funrun seul avec
   `scripts/coolify-deploy.sh service <uuid funrun> <sha> FUNRUN_SHA`, et ne
   passer à l'étape 7 qu'avec un conteneur funrun sain.

### Suivi de funrun (page admin « Fonctions »)

`/admin/functions` du dashboard, réservée aux administrateurs. Elle ne lit
rien dans la base Convex : tant qu'elle est ouverte et visible, elle appelle
toutes les 15 s l'action Convex `funrun.snapshot`, qui interroge la gateway
(`GET /internal/funrun/snapshot`, `GATEWAY_SYNC_SECRET`), qui relaie
`GET /admin/snapshot` de funrun (réseau interne, `FUNCTIONS_TOKEN`, sans
en-tête de compte ; le proxy utilisateur n'y accède jamais). Coût Convex nul
quand personne ne regarde, ~240 appels d'action par heure de consultation.

funrun garde lui-même l'historique, borné : compteurs par compte et par jour
(400 jours, table `measurements`, dont les issues : réussies, erreur du
programme, CPU, lecture, durée, mémoire, sandbox, annulées, budget, autres
limites, panne interne, refus pour file pleine), tendance par tranches de
5 min (48 h), 200 derniers échecs des programmes, échecs dus au service et
incidents (trois listes séparées), 100 derniers
démarrages (avec arrêt propre ou non). Écrits environ chaque minute et à
l'arrêt. Chaque incident est aussi dans les journaux (`execution_failed`,
`sandbox_crashed`, `sandbox_memory_limit`, `sandbox_killed`,
`live_index_restart`, `store_error`…, une répétition au plus par minute).
**Aucune alerte automatique** : un funrun ou une gateway arrêté s'affiche en
rouge sur la page (« funrun injoignable » / « gateway injoignable », avec
l'heure de la dernière réponse), les coupures passées dans « Redémarrages » et
les trous de la courbe 24 h.

Pour l'activer : `npx convex env set GATEWAY_URL https://api.…` (le
`GATEWAY_SYNC_SECRET` est déjà posé des deux côtés).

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

La fusion des courbes réutilise directement les agrégats lorsque les minutes
importées ne chevauchent aucune minute de la même série pool/devise. Elle ne relit
les anciens blocs que si l'insertion au milieu de la journée crée un chevauchement
qui impose de reconstruire l'ordre fournisseur, avant la transaction d'écriture
SQLite. Une publication échouée remet `addrs.bin` à sa longueur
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
et aucun RPC. La rétention (30 jours par défaut, fichier `live/retention_days`
du volume) et la suppression des signatures après 2 h sont gérées uniquement
par le processus de conversion. Ne jamais lancer deux `thp2-live` sur le même
volume ou deux connexions WSS PumpAPI depuis la même IP. `materialize` est une
commande interne supervisée ; ne pas la lancer indépendamment du collecteur.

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

### Sauvegarde et restauration

Il n’y a plus de sauvegarde propre à `token-api`. Sauvegarder le magasin THP2
complet, **collecteur arrêté**, pour obtenir un ensemble cohérent :
`index.sqlite`, `addrs.bin`, `report.json`, `hours/`, `live/` et ses marqueurs.
Ne pas copier uniquement l’index pendant une réparation ou une purge.
Restaurer cet ensemble collecteur et API arrêtés, puis reprendre le collecteur
avant l’API. `history2 verify MAGASIN` contrôle le magasin restauré.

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

Les requêtes utilisent de courts instantanés SQLite en lecture seule. Avec le
journal DELETE actuel de THP2, une lecture peut retarder le commit du collecteur ;
les limites de travail empêchent les parcours historiques illimités. Un bloc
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
