#!/usr/bin/env bash
# Install as a forced command for the CI verification key on the Compose host:
#   command="/path/coolify-service-status.sh [funrun resource uuid]",restrict ssh-ed25519 ...
# The client names the service (scripts/coolify-deploy.py): "rust" (the default)
# or "funrun", which needs the funrun resource uuid as the forced command's argument.
# Fixed names and fields: no arbitrary command or access to container environment.
set -euo pipefail
case ${SSH_ORIGINAL_COMMAND:-rust} in
  rust) pattern='^/(thp2-live|thp2-order|thp2-derived|thp2-snapshots|thp2-quotes|thp2-burns|thp2-repair|token-api)-6u5xevgcihosduqswjogl2jl$' ;;
  funrun)
    [[ ${1:-} =~ ^[a-z0-9]+$ ]] || { echo 'funrun resource uuid not configured' >&2; exit 2; }
    pattern="^/funrun-$1\$" ;;
  *) echo 'unknown service' >&2; exit 2 ;;
esac
ids=$(sudo -n docker ps --all --filter "name=$pattern" --format '{{.ID}}')
[[ -n $ids ]] || exit 0
read -r -a container_ids <<< "${ids//$'\n'/ }"
exec sudo -n docker inspect --format '{"name":{{json .Name}},"id":{{json .Id}},"image":{{json .Config.Image}},"status":{{json .State.Status}},"health":{{with index .State "Health"}}{{json .Status}}{{else}}"none"{{end}}}' "${container_ids[@]}"
