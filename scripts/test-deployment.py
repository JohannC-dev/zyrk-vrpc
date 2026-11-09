#!/usr/bin/env python3
"""Check image selection and the rendered Rust Compose configuration."""

import itertools
import json
import os
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent.parent
workflow = (root / '.github/workflows/ci.yml').read_text()
script = workflow.split("          python3 - <<'PY' >> \"$GITHUB_OUTPUT\"\n", 1)[1].split('\n          PY', 1)[0]
script = '\n'.join(line[10:] for line in script.splitlines())
names = ('rust', 'gateway', 'dashboard', 'funrun')
for flags in itertools.product(('false', 'true'), repeat=len(names)):
    env = os.environ | {name.upper() + '_CHANGED': flag for name, flag in zip(names, flags)}
    output = subprocess.check_output(['python3', '-c', script], env=env, text=True)
    images = json.loads(output.removeprefix('images='))
    assert [image['name'] for image in images] == [name for name, flag in zip(names, flags) if flag == 'true']
    for image in images:
        assert (root / image['context']).is_dir() and (root / image['file']).is_file()

compose = ['docker', 'compose', '-f', str(root / 'deploy/rust.compose.yml'), 'config']
env = os.environ | {'GHCR_OWNER': 'johannc-dev', 'RUST_SHA': 'abc1234', 'INTERNAL_TOKEN': 'test'}
config = json.loads(subprocess.check_output(compose + ['--format', 'json'], env=env, text=True))
services = config['services']
assert sorted(services) == ['thp2-live', 'token-api']
for name in services:
    assert services[name]['image'] == 'ghcr.io/johannc-dev/token-history-rust:abc1234'
# Un seul écrivain : le collecteur monte le volume en écriture, l'API en lecture seule.
live = services['thp2-live']
assert live['command'] == ['history2', 'live', '/data/thp2']
live_mount = live['volumes'][0]
assert live_mount['type'] == 'volume' and live_mount['source'] == 'thp2-data' and not live_mount.get('read_only')
assert services['token-api']['read_only']
mount = services['token-api']['volumes'][0]
assert mount['type'] == 'volume' and mount['source'] == 'thp2-data' and mount['read_only']
assert mount['target'] == '/data' and '/data/thp2' in services['token-api']['command']
assert 'TOKEN_HISTORY_RPC' not in services['token-api']['environment']
assert '--data' not in services['token-api']['command']
assert '127.0.0.1:8787/health/live' in services['token-api']['healthcheck']['test'][1]
env.pop('GHCR_OWNER')
result = subprocess.run(compose, env=env, capture_output=True, text=True)
assert result.returncode != 0 and 'GHCR_OWNER' in result.stderr
funrun_env = os.environ | {'GHCR_OWNER': 'johannc-dev', 'FUNRUN_SHA': 'abc1234', 'FUNCTIONS_TOKEN': 's' * 32,
                           'INTERNAL_TOKEN': 'i' * 32, 'BACKEND_NETWORK': 'private-test', 'THP2_VOLUME': 'rust_thp2-data'}
funrun_compose = ['docker', 'compose', '-f', str(root / 'deploy/funrun.compose.yml'), 'config']
funrun_config = json.loads(subprocess.check_output(funrun_compose + ['--format', 'json'], env=funrun_env, text=True))
# The gateway reaches it at http://funrun:8790; the CI verifier expects the container funrun-<uuid>.
assert sorted(funrun_config['services']) == ['funrun']
runtime = funrun_config['services']['funrun']
assert runtime['image'] == 'ghcr.io/johannc-dev/token-history-funrun:abc1234'
assert not runtime.get('ports')
assert runtime['read_only'] and runtime['cap_drop'] == ['ALL']
assert 'no-new-privileges:true' in runtime['security_opt']
# Custom AppArmor profile (docker-default + userns), never unconfined.
assert 'apparmor=funrun' in runtime['security_opt'] and 'apparmor=unconfined' not in runtime['security_opt']
assert (root / 'deploy/apparmor/funrun').read_text().count('profile funrun ') == 1
assert runtime['networks'].keys() == {'backend'} and funrun_config['networks']['backend']['external']
assert '127.0.0.1:8790/health/live' in ' '.join(runtime['healthcheck']['test'])
# THP2 is the token-api volume, read-only here (thp2-live stays the only writer).
thp2 = [mount for mount in runtime['volumes'] if mount['source'] == 'thp2-data']
assert len(thp2) == 1 and thp2[0]['read_only']
assert funrun_config['volumes']['thp2-data'] == {'name': 'rust_thp2-data', 'external': True}
funrun_env.pop('THP2_VOLUME')
result = subprocess.run(funrun_compose, env=funrun_env, capture_output=True, text=True)
# Coolify refuses ${VAR:?} in external names: an unset THP2_VOLUME is only a warning here,
# and `up` then fails on a missing external volume.
assert 'THP2_VOLUME' in result.stderr
assert funrun_config['networks']['backend']['name'] == 'private-test'
print('Deployment configuration checks passed')
