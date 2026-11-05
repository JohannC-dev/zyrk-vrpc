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
names = ('rust', 'gateway', 'dashboard')
for flags in itertools.product(('false', 'true'), repeat=len(names)):
    env = os.environ | {name.upper() + '_CHANGED': flag for name, flag in zip(names, flags)}
    output = subprocess.check_output(['python3', '-c', script], env=env, text=True)
    images = json.loads(output.removeprefix('images='))
    assert [image['name'] for image in images] == [name for name, flag in zip(names, flags) if flag == 'true']
    for image in images:
        assert (root / image['context']).is_dir() and (root / image['file']).is_file()

compose = ['docker', 'compose', '-f', str(root / 'deploy/rust.compose.yml'), 'config']
env = os.environ | {
    'GHCR_OWNER': 'johannc-dev', 'RUST_SHA': 'abc1234',
    'INTERNAL_TOKEN': 'test', 'TOKEN_HISTORY_RPC': 'https://example.com',
}
config = json.loads(subprocess.check_output(compose + ['--format', 'json'], env=env, text=True))
services = config['services']
assert services['thp2-live']['image'] == services['token-api']['image'] == 'ghcr.io/johannc-dev/token-history-rust:abc1234'
assert 'healthcheck' not in services['thp2-live']
assert '127.0.0.1:8787/health/live' in services['token-api']['healthcheck']['test'][1]
env.pop('GHCR_OWNER')
result = subprocess.run(compose, env=env, capture_output=True, text=True)
assert result.returncode != 0 and 'GHCR_OWNER' in result.stderr
print('Deployment configuration checks passed')
