#!/usr/bin/env bash
# Met à jour le tag d'image d'une ressource Coolify v4 puis la déploie et attend
# la fin. API vérifiée sur l'openapi.json de Coolify v4.6.0.
#
#   coolify-deploy.sh application <uuid> <sha>   # ressource « Docker Image »
#   coolify-deploy.sh service <uuid> <sha> [ENV_KEY]  # compose, défaut RUST_SHA
#
# Env : COOLIFY_URL (https://coolify.example.com), COOLIFY_TOKEN (jeton API,
# permission deploy + write). Échoue si le déploiement n'aboutit pas à temps.
set -euo pipefail
kind=$1 uuid=$2 sha=$3 key=${4:-RUST_SHA}
: "${COOLIFY_URL:?}" "${COOLIFY_TOKEN:?}"
[[ $sha =~ ^[0-9a-f]{7,40}$ ]] || { echo "invalid sha: $sha" >&2; exit 2; }
api() { curl -fsS -H "Authorization: Bearer $COOLIFY_TOKEN" -H "Content-Type: application/json" "$@"; }

case $kind in
  application) api -X PATCH "$COOLIFY_URL/api/v1/applications/$uuid" -d "{\"docker_registry_image_tag\":\"$sha\"}" >/dev/null ;;
  service)     api -X PATCH "$COOLIFY_URL/api/v1/services/$uuid/envs" -d "{\"key\":\"$key\",\"value\":\"$sha\"}" >/dev/null ;;
  *) echo "kind must be application|service" >&2; exit 2 ;;
esac

dep=$(api -X POST "$COOLIFY_URL/api/v1/deploy?uuid=$uuid&force=false" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["deployments"][0]["deployment_uuid"])')
echo "deployment $dep ($kind $uuid -> $sha)"

for _ in $(seq 1 120); do   # 10 min max
  status=$(api "$COOLIFY_URL/api/v1/deployments/$dep" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))')
  case $status in
    finished) echo "finished"; exit 0 ;;
    failed|cancelled*) echo "deployment $status" >&2; exit 1 ;;
  esac
  sleep 5
done
echo "timeout waiting for deployment $dep (last status: $status)" >&2; exit 1
