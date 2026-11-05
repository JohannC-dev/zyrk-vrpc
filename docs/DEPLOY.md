# Déploiement, mise à jour et reprise

Rien n'a été déployé. Ce document décrit la cible ; les capacités exactes de
l'instance Coolify (compose multi-services, volumes nommés, `stop_grace_period`,
healthchecks, webhooks, proxy WebSocket) **doivent être vérifiées avant configuration**.

## Topologie

| VPS | Services | Exposition |
| --- | --- | --- |
| Contabo | service compose **rust** (`thp2-live` + `token-api`, `deploy/rust.compose.yml`) et application **gateway** (image Phoenix), deux ressources séparées | seul `gateway` via le proxy HTTPS/WSS de Coolify |
| Hetzner | `dashboard` (Next) | HTTPS |
| Convex cloud | fonctions `dashboard/convex` | `*.convex.cloud` / `*.convex.site` |

Ne pas supposer qu'un réseau Docker Coolify relie les deux VPS : le dashboard ne
parle qu'à Convex ; Phoenix parle à Convex par HTTPS public (`CONVEX_SITE_URL`).

## Secrets (jamais dans le dépôt)

| Variable | Où | Rôle |
| --- | --- | --- |
| `INTERNAL_TOKEN` | token-api, gateway | API privée Rust |
| `TOKEN_HISTORY_RPC` | token-api | RPC avec `getBlock` finalisé (sans lui : aucune publication) |
| `SECRET_KEY_BASE`, `PHX_HOST` | gateway | Phoenix |
| `GATEWAY_SYNC_SECRET` | gateway **et** Convex (`npx convex env set`) | synchro clés/usage |
| `CONVEX_SITE_URL` | gateway | `https://<deployment>.convex.site` |
| `ADMIN_EMAILS` | Convex | amorçage des administrateurs (e-mails Google vérifiés) |
| `AUTH_PRIVATE_KEY`, `AUTH_JWKS` | Convex | Convex Auth v2 (`npx @convex-dev/auth@beta` les génère et les pose) |
| `AUTH_GOOGLE_CLIENT_ID`, `AUTH_GOOGLE_CLIENT_SECRET` | Convex | client OAuth Google ; redirection `<CONVEX_SITE_URL>/oauth/google/callback` |
| `DASHBOARD_ORIGINS` | Convex | origines du dashboard autorisées en retour OAuth |
| `CONVEX_DEV_DEPLOY_KEY` | secret CI | codegen Convex (composants) en CI |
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
   minuscules, par exemple `johannc-dev`), `INTERNAL_TOKEN`, `TOKEN_HISTORY_RPC`,
   `RETENTION_DAYS`, et `RUST_SHA` initial. Activer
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
   - secrets : `COOLIFY_TOKEN` (jeton API Coolify, permissions write + deploy),
     `CONVEX_DEV_DEPLOY_KEY`.

À chaque push sur `main` : tests des services modifiés → images `:<sha>` →
`scripts/coolify-deploy.sh` met le tag (`docker_registry_image_tag` pour une
application, variable `RUST_SHA` pour le service) puis appelle `/api/v1/deploy`
et attend `finished`, dans l'ordre Rust → gateway → dashboard. Une modification
du seul site ne touche ni Rust ni Phoenix. Script testé contre un faux serveur
reproduisant l'API ; pas encore contre ton instance.

**Rollback d'image** : relancer le script avec l'ancien SHA
(`COOLIFY_URL=… COOLIFY_TOKEN=… scripts/coolify-deploy.sh application <uuid> <ancien-sha>`).

## Données Rust

Volume persistant `rust-data` monté sur `/data` : `thp2/` (collecteur) et
`serve/serve.sqlite` (+ `-wal`, `writer.lock`). Hors conteneur, sauvegardé.

* **Sauvegarde à chaud** : `token-api backup --data /data/serve --to /backup/serve-<date>.sqlite`
  (connexion lecture seule, `VACUUM INTO` : instantané cohérent pendant que
  l'écrivain tourne), par exemple via `docker exec` quotidien vers un volume de
  sauvegarde puis copie hors VPS. THP2 : copie de `thp2/index.sqlite` et des
  répertoires `hours/` scellés (immuables), `thp2-live` arrêté pour un instantané
  cohérent de l'index.
* **Restauration testée** : `tests/serve.rs::backup_and_schema_guard` vérifie que la
  sauvegarde est lisible et au bon schéma. Une restauration remplace
  `serve.sqlite` et supprime `-wal`/`-shm` pendant que `token-api` est arrêté.
  Phoenix détecte le recul de `headSeq` et se recale sans replay.

### Migration des anciennes preuves de finalité

Le schéma 3 retire les preuves des schémas précédents qui ne conservaient pas
la devise et les décimales canoniques. Avant cette mise à jour, sauvegarder
`serve.sqlite` avec la commande ci-dessus. Au démarrage, les opérations retenues
repassent en attente, les agrégats dérivés sont effacés puis reconstruits après
vérification RPC. Le compteur de publication conserve sa valeur maximale.
Les journaux fournisseur restent intacts.

Les opérations déjà purgées ne permettent pas de reconstruire les anciens
cumuls. Une base contenant d'anciennes preuves reçoit donc un trou de couverture
conservateur ; les anciennes garanties de cumul complet sont retirées. Pour
revenir au binaire précédent, restaurer la sauvegarde prise avant migration.

## Ordre de déploiement

1. CI verte sur `main` ; images `…:<sha>` publiées pour les services modifiés.
2. Rust (`token-api`, `thp2-live`) : **arrêt puis démarrage**, jamais deux
   instances sur le volume. SIGTERM → fin de la transaction en cours, checkpoint
   WAL, drainage HTTP 2 s, sortie. Au démarrage : migrations de schéma, reprise
   des journaux à la position durable (idempotent), rattrapage de la
   vérification. Pendant la coupure, Phoenix répond `503 history_unavailable`
   (`Retry-After: 5`) et pousse `status: unavailable` sur les WS.
3. Convex : déployer les fonctions et le schéma (`npx convex deploy`) avant le
   nouveau gateway, notamment les routes de compteurs cumulatifs et leur tâche
   de nettoyage. Ce protocole interne exige les versions correspondantes des
   deux services ; prévoir la coupure du gateway lors du changement de protocole.
4. Phoenix : SIGTERM → drainage HTTP 15 s, fermeture WS 10 s ; clients reconnectent
   et se réabonnent (voir `docs/API.md`). Signaux manqués pendant la coupure : perdus (accepté).
5. Next : déployer l'image du dashboard.

Coupures courtes maîtrisées ; aucune haute disponibilité annoncée.

## Rollback

* **Image** : redéployer le tag SHA précédent. Possible tant que le schéma de la
  base n'a pas avancé : un binaire refuse une base d'un `user_version` plus récent
  (pas de corruption silencieuse).
* **Données** : rollback image ≠ rollback données. Si une migration a été
  appliquée, restaurer la sauvegarde prise **avant** le déploiement (les
  opérations publiées depuis seront re-publiées par re-vérification si les
  journaux et le RPC sont encore disponibles ; sinon trou de couverture).
* Les migrations préservent les données source. Toute invalidation d'agrégats
  ou de preuves dérivés doit avoir une procédure de reprise documentée, comme
  la migration du schéma 3 ci-dessus.

## Readiness et liveness

| Service | Liveness | Readiness |
| --- | --- | --- |
| token-api | `/health/live` | `/health/ready` : heartbeat écrivain ≤ 15 s, non drainé |
| gateway | `/health/live` | `/health/ready` : cache de clés frais (sinon 503) |

## Reprise après incident

* **Crash token-api** : transactions atomiques ; au redémarrage, reprise depuis la
  position durable par journal (clé = heure + inode). Doublons impossibles
  (identité de contenu, `INSERT OR IGNORE`).
* **Journal réécrit après crash du collecteur** : nouvel inode → relu depuis le
  début, sans doublon.
* **Collecteur arrêté** : `history2` enregistre un trou ; les tokens créés avant
  la fin du trou perdent la garantie de cumul (signaux en attente).
* **Coupure > 48 h de token-api** : journaux scellés supprimés → non publiables,
  trou de couverture. Un checkpoint ne récupère pas un flux manqué.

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
