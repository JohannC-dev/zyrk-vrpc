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
names = ('rust', 'gateway', 'dashboard', 'functions')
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
functions_config = json.loads(subprocess.check_output(
    ['docker', 'compose', '-f', str(root / 'deploy/functions.compose.yml'), 'config', '--format', 'json'],
    env=os.environ | {'GHCR_OWNER': 'johannc-dev', 'FUNCTIONS_SHA': 'abc1234', 'FUNCTIONS_TOKEN': 's' * 32, 'INTERNAL_TOKEN': 'i' * 32, 'BACKEND_NETWORK': 'private-test'},
    text=True,
))
runtime = functions_config['services']['functions']
assert runtime['image'] == 'ghcr.io/johannc-dev/token-history-functions:abc1234'
assert not runtime.get('ports')
assert runtime['read_only'] and runtime['cap_drop'] == ['ALL']
assert runtime['mem_limit'] == '2147483648' or runtime['mem_limit'] == 2147483648
assert runtime['pids_limit'] == 128
assert functions_config['networks']['backend']['external']
print('Deployment configuration checks passed')
