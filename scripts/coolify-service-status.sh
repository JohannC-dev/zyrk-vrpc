#!/usr/bin/env bash
# Install as a forced command for the CI verification key on the Rust host.
# Fixed names and fields: no arbitrary command or access to container environment.
set -euo pipefail
ids=$(sudo -n docker ps --all --filter 'name=^/(thp2-live|token-api)-6u5xevgcihosduqswjogl2jl$' --format '{{.ID}}')
[[ -n $ids ]] || exit 0
read -r -a container_ids <<< "${ids//$'\n'/ }"
exec sudo -n docker inspect --format '{"name":{{json .Name}},"id":{{json .Id}},"image":{{json .Config.Image}},"status":{{json .State.Status}},"health":{{with index .State "Health"}}{{json .Status}}{{else}}"none"{{end}}}' "${container_ids[@]}"
