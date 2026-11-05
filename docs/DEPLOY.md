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
rien : il tire les images `ghcr.io/<owner>/token-history-<service>:<sha>`
publiées par la CI, uniquement pour les services modifiés.

1. **Registre** : si les paquets GHCR sont privés, sur chaque serveur
   `docker login ghcr.io` avec un jeton GitHub `read:packages` (ou rendre les
   paquets publics).
2. **Contabo, service « rust »** : ressource *Docker Compose (raw)* avec le contenu
   de `deploy/rust.compose.yml` (remplacer `OWNER`), variables `INTERNAL_TOKEN`,
   `TOKEN_HISTORY_RPC`, `RETENTION_DAYS`, et `RUST_SHA` initial. Activer
   *Connect to predefined network*. Pas de domaine. Auto-deploy Git désactivé.
   Le compose lui-même n'est pas mis à jour par la CI : le recopier à la main
   s'il change.
3. **Contabo, application « gateway »** : ressource *Docker Image*
   `ghcr.io/<owner>/token-history-gateway`, port 4000, domaine `https://api.…`,
   *Connect to predefined network* activé, variables de `deploy/contabo.env.example`.
   `RUST_API_URL=http://<conteneur token-api>:8787` : relever le nom réel du
   conteneur (`docker ps` sur Contabo, de la forme `token-api-<uuid du service>`)
   et vérifier `docker exec <gateway> wget -qO- http://<nom>:8787/health/live`.
4. **Hetzner, application « dashboard »** : *Docker Image*
   `ghcr.io/<owner>/token-history-dashboard`, port 3000, domaine du site.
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

## Ordre de déploiement

1. CI verte sur `main` ; images `…:<sha>` publiées pour les services modifiés.
2. Rust (`token-api`, `thp2-live`) : **arrêt puis démarrage**, jamais deux
   instances sur le volume. SIGTERM → fin de la transaction en cours, checkpoint
   WAL, drainage HTTP 2 s, sortie. Au démarrage : migrations additives, reprise
   des journaux à la position durable (idempotent), rattrapage de la
   vérification. Pendant la coupure, Phoenix répond `503 history_unavailable`
   (`Retry-After: 5`) et pousse `status: unavailable` sur les WS.
3. Phoenix : SIGTERM → drainage HTTP 15 s, fermeture WS 10 s ; clients reconnectent
   et se réabonnent (voir `docs/API.md`). Signaux manqués pendant la coupure : perdus (accepté).
4. Next/Convex : `npx convex deploy` (fonctions additives d'abord) puis image Next.

Coupures courtes maîtrisées ; aucune haute disponibilité annoncée.

## Rollback

* **Image** : redéployer le tag SHA précédent. Possible tant que le schéma de la
  base n'a pas avancé : un binaire refuse une base d'un `user_version` plus récent
  (pas de corruption silencieuse).
* **Données** : rollback image ≠ rollback données. Si une migration a été
  appliquée, restaurer la sauvegarde prise **avant** le déploiement (les
  opérations publiées depuis seront re-publiées par re-vérification si les
  journaux et le RPC sont encore disponibles ; sinon trou de couverture).
* Toute migration doit être additive ; une migration destructive exige une
  nouvelle version de contrat et une procédure dédiée.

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
