#!/usr/bin/env python3
"""Check image selection and the rendered Rust Compose configuration."""

import itertools
import re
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
assert sorted(services) == ['thp2-burns', 'thp2-derived', 'thp2-live', 'thp2-order', 'thp2-quotes', 'thp2-repair', 'thp2-snapshots', 'token-api']
for name in services:
    assert services[name]['image'] == 'ghcr.io/johannc-dev/token-history-rust:abc1234'
# Un seul écrivain : le collecteur monte le volume en écriture, l'API en lecture seule.
live = services['thp2-live']
assert live['command'] == ['history2', 'live', '/data/thp2']
live_mount = live['volumes'][0]
assert live_mount['type'] == 'volume' and live_mount['source'] == 'thp2-data' and not live_mount.get('read_only')
# Ordre on-chain : le magasin en lecture seule, seul thp2/order (order.t2)
# en écriture ; priorité basse et plafonné pour ne pas affamer thp2-live.
order = services['thp2-order']
assert order['command'] == ['nice', '-n', '10', 'history2', 'order-hours', '/data/thp2', '--loop', '60']
order_mount, order_rw, order_index = order['volumes']
assert order_mount['type'] == 'volume' and order_mount['source'] == 'thp2-data' and order_mount['target'] == '/data'
assert order_mount.get('read_only')
assert order_rw['source'] == 'thp2-data' and order_rw['target'] == '/data/thp2/order'
assert order_rw['volume']['subpath'] == 'thp2/order' and not order_rw.get('read_only')
assert order['read_only'] and 'thp2-live' in order['depends_on']
assert order['restart'] == 'unless-stopped' and order.get('stop_grace_period')
assert order['mem_limit'] and order['cpus'] and 'healthcheck' not in order
# Colonnes pré-décodées : le magasin en lecture seule, seul thp2/derived
# (cols.t2) en écriture ; priorité basse et plafonné comme thp2-order.
derived = services['thp2-derived']
assert derived['command'] == ['nice', '-n', '10', 'thp2-derived', 'fill', '/data/thp2', '--loop', '60']
derived_mount, derived_rw, derived_index = derived['volumes']
assert derived_mount['source'] == 'thp2-data' and derived_mount['target'] == '/data' and derived_mount.get('read_only')
assert derived_rw['source'] == 'thp2-data' and derived_rw['target'] == '/data/thp2/derived'
assert derived_rw['volume']['subpath'] == 'thp2/derived' and not derived_rw.get('read_only')
assert derived['read_only'] and 'thp2-live' in derived['depends_on']
assert derived['restart'] == 'unless-stopped' and derived.get('stop_grace_period')
assert derived['mem_limit'] and derived['cpus'] and 'healthcheck' not in derived
# Instantanés de tokens : mêmes montages que thp2-derived (snap.t2 dans thp2/derived).
snaps = services['thp2-snapshots']
assert snaps['command'] == ['nice', '-n', '10', 'thp2-snapshots', 'fill', '/data/thp2', '--loop', '60']
snaps_mount, snaps_rw, snaps_index = snaps['volumes']
assert snaps_mount['source'] == 'thp2-data' and snaps_mount['target'] == '/data' and snaps_mount.get('read_only')
assert snaps_rw['target'] == '/data/thp2/derived' and snaps_rw['volume']['subpath'] == 'thp2/derived'
assert not snaps_rw.get('read_only') and snaps['read_only'] and 'thp2-live' in snaps['depends_on']
assert snaps['mem_limit'] and snaps['cpus'] and 'healthcheck' not in snaps
# Réparation automatique : le magasin en lecture seule, thp2/live (patchs,
# demandes) en écriture ; éteinte par défaut.
repair = services['thp2-repair']
assert repair['command'] == ['nice', '-n', '15', 'history2', 'chain-repair', '/data/thp2', '--loop', '300']
repair_mount, repair_rw, repair_index = repair['volumes']
assert repair_mount['target'] == '/data' and repair_mount.get('read_only')
assert repair_rw['target'] == '/data/thp2/live' and repair_rw['volume']['subpath'] == 'thp2/live'
assert not repair_rw.get('read_only') and repair['read_only'] and 'thp2-live' in repair['depends_on']
assert repair['environment']['TOKEN_HISTORY_CHAIN_REPAIR'] == 'off'
assert repair['mem_limit'] and repair['cpus'] and 'healthcheck' not in repair
# Cotations SOL : le magasin en lecture seule, seul thp2/quotes en écriture.
quotes = services['thp2-quotes']
assert quotes['command'] == ['nice', '-n', '10', 'thp2-quotes', '/data/thp2']
quotes_mount, quotes_rw = quotes['volumes']
assert quotes_mount['source'] == 'thp2-data' and quotes_mount['target'] == '/data' and quotes_mount.get('read_only')
assert quotes_rw['target'] == '/data/thp2/quotes' and quotes_rw['volume']['subpath'] == 'thp2/quotes'
assert not quotes_rw.get('read_only') and quotes['read_only'] and 'thp2-live' in quotes['depends_on']
assert quotes['mem_limit'] and quotes['cpus'] and 'healthcheck' not in quotes
# Burns SPL (SQD Portal) : le magasin en lecture seule, seul thp2/burns en écriture.
burns = services['thp2-burns']
assert burns['command'] == ['nice', '-n', '10', 'thp2-burns', '/data/thp2', '--loop', '60']
burns_mount, burns_rw, burns_index = burns['volumes']
assert burns_mount['source'] == 'thp2-data' and burns_mount['target'] == '/data' and burns_mount.get('read_only')
assert burns_rw['target'] == '/data/thp2/burns' and burns_rw['volume']['subpath'] == 'thp2/burns'
assert not burns_rw.get('read_only') and burns['read_only'] and 'thp2-live' in burns['depends_on']
assert burns['mem_limit'] and burns['cpus'] and 'healthcheck' not in burns
assert 'thp2-burns' in (root / 'Dockerfile').read_text()
# Index en WAL : chaque lecteur de l'index écrit son -shm, dans le seul
# sous-dossier thp2/index monté en écriture ; thp2-quotes ne lit pas l'index.
def index_rw(m):
    return (m['type'] == 'volume' and m['source'] == 'thp2-data' and m['target'] == '/data/thp2/index'
            and m.get('volume', {}).get('subpath') == 'thp2/index' and not m.get('read_only'))
for m in (order_index, derived_index, snaps_index, burns_index):
    assert index_rw(m), m
assert not any(m['target'] == '/data/thp2/index' for m in quotes['volumes'])
assert services['token-api']['read_only']
mount, api_index, cache = services['token-api']['volumes']
assert index_rw(api_index), api_index
assert mount['type'] == 'volume' and mount['source'] == 'thp2-data' and mount['read_only']
# The only place token-api writes (its root is read-only): replay runs and
# SQLite's temporary files, on a volume of its own the image's `app` owns.
assert cache['type'] == 'volume' and cache['source'] == 'token-api-cache' and not cache.get('read_only')
assert cache['target'] == '/var/cache/token-api'
api_env = services['token-api']['environment']
assert api_env['TOKEN_API_REPLAY_DIR'].startswith(cache['target'] + '/')
assert api_env['TMPDIR'] == cache['target'] and api_env['TOKEN_API_REPLAY_CACHE_HOURS'] == '12'
assert 'install -d -o app -g app -m 0700 /var/cache/token-api' in (root / 'Dockerfile').read_text()
assert mount['target'] == '/data' and '/data/thp2' in services['token-api']['command']
assert 'TOKEN_HISTORY_RPC' not in services['token-api']['environment']
assert '--data' not in services['token-api']['command']
assert '127.0.0.1:8787/health/live' in services['token-api']['healthcheck']['test'][1]
env.pop('GHCR_OWNER')
result = subprocess.run(compose, env=env, capture_output=True, text=True)
assert result.returncode != 0 and 'GHCR_OWNER' in result.stderr
funrun_env = os.environ | {'FUNRUN_SHA': 'abc1234', 'FUNCTIONS_TOKEN': 's' * 32, 'INTERNAL_TOKEN': 'i' * 32}
funrun_compose = ['docker', 'compose', '-f', str(root / 'deploy/funrun.compose.yml'), 'config']
funrun_config = json.loads(subprocess.check_output(funrun_compose + ['--format', 'json'], env=funrun_env, text=True))
# The gateway reaches it at http://funrun-<uuid>:8790; the CI verifier expects that container.
assert sorted(funrun_config['services']) == ['funrun']
runtime = funrun_config['services']['funrun']
assert runtime['image'] == 'ghcr.io/johannc-dev/token-history-funrun:abc1234'
# Required: the CI-set tag and two secrets. Tunables must have a ${VAR:-default}.
compose_text = (root / 'deploy/funrun.compose.yml').read_text()
required = set(re.findall(r'\$\{([A-Z_]+)\}', compose_text))
assert required == {'FUNRUN_SHA', 'FUNCTIONS_TOKEN', 'INTERNAL_TOKEN'}, required
tunables = set(re.findall(r'\$\{([A-Z_]+):-', compose_text))
assert tunables == {'FUNRUN_MAX_SANDBOXES', 'FUNRUN_MAX_RUNNING', 'FUNRUN_SANDBOX_RSS_BYTES', 'FUNRUN_SANDBOX_IDLE_MS',
                    'FUNRUN_SANDBOX_RECYCLE_PERCENT', 'FUNRUN_SANDBOX_TRIM_PERCENT', 'FUNRUN_SANDBOX_SHED_PERCENT',
                    'FUNRUN_MAX_PROGRAMS',
                    'FUNRUN_ACCOUNT_PARALLEL', 'FUNRUN_ACCOUNT_QUEUED', 'FUNRUN_WORKFLOW_CPU_MS', 'FUNRUN_EXEC_CPU_MS',
                    'FUNRUN_WORKFLOW_READ_MS', 'FUNRUN_WORKFLOW_READ_MB', 'FUNRUN_EXEC_READ_MS',
                    'FUNRUN_EXEC_WALL_MS', 'FUNRUN_EXEC_READ_WAIT_MS', 'FUNRUN_EXEC_READ_CALL_WAIT_MS', 'FUNRUN_READ_LIMIT_MODE',
                    'FUNRUN_METER_EXEC_READ_MB', 'FUNRUN_METER_EXEC_READ_MS', 'FUNRUN_METER_WORKFLOW_READ_MB',
                    'FUNRUN_METER_WORKFLOW_READ_MS', 'FUNRUN_EXEC_EVENT_INPUT_KB', 'FUNRUN_EXEC_HEAP_MB', 'FUNRUN_MEM_LIMIT', 'FUNRUN_CPUS',
                    'FUNRUN_EXEC_STORAGE_MB', 'FUNRUN_STORAGE_DIR', 'FUNRUN_STORAGE_SHORT_QUOTA_MB',
                    'FUNRUN_STORAGE_SHORT_TTL_HOURS', 'FUNRUN_STORAGE_LONG_QUOTA_MB', 'FUNRUN_STORAGE_LONG_TTL_HOURS',
                    'FUNRUN_STORAGE_MAX_OBJECT_MB', 'FUNRUN_STORAGE_DURABLE_MB',
                    'FUNRUN_STORAGE_MAX_OBJECTS', 'FUNRUN_STORAGE_MIN_OBJECT_BYTES', 'FUNRUN_STORAGE_DISK_CAP_GB', 'FUNRUN_STORAGE_MIN_FREE_GB',
                    'FUNRUN_REPLAY_CONCURRENT', 'FUNRUN_REPLAY_GLOBAL', 'FUNRUN_REPLAY_PARALLEL',
                    'FUNRUN_REPLAY_MAX_WINDOW_MS', 'FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS', 'FUNRUN_REPLAY_MAX_MINTS',
                    'FUNRUN_REPLAY_CPU_MS', 'FUNRUN_REPLAY_READ_MB', 'FUNRUN_REPLAY_MAX_DELIVERIES', 'FUNRUN_REPLAY_MAX_EVENTS',
                    'FUNRUN_REPLAY_SOURCE_WAIT_MS', 'FUNRUN_REPLAY_MAX_DURATION_MS', 'FUNRUN_REPLAY_FEED_MB',
                    'FUNRUN_REPLAY_FEED_ACCOUNT_MB', 'FUNRUN_REPLAY_FEED_WAIT_MS', 'FUNRUN_SANDBOX_HOLD_MS',
                    'FUNRUN_ACCOUNT_OPS_PER_SEC', 'FUNRUN_STORAGE_DURABLE_RESERVE_GB', 'FUNRUN_STORAGE_ACCOUNT_IO_MBPS',
                    'FUNRUN_STORAGE_HTTP_PER_ACCOUNT', 'FUNRUN_STORAGE_HTTP_GLOBAL', 'FUNRUN_STORAGE_HTTP_MIN_KBPS',
                    'FUNRUN_EXPORT_GLOBAL',
                    'FUNRUN_EXPORT_MAX_HOURS', 'FUNRUN_EXPORT_MAX_MB', 'FUNRUN_EXPORT_READ_MS',
                    'FUNRUN_EXEC_COMPUTE_MS', 'FUNRUN_EXPORT_COMPUTE_GLOBAL', 'FUNRUN_COMPUTE_DAILY_S', 'FUNRUN_ADAPTIVE_SAFE'}, tunables
# Every tunable funrun reads (main.rs, export.rs) is in the compose, with the
# code's default (so the compose never silently changes a limit).
code = '\n'.join((root / f).read_text() for f in ['crates/funrun/src/main.rs', 'crates/funrun/src/export.rs'])
read = set(re.findall(r'"(FUNRUN_(?:REPLAY|EXPORT|STORAGE|EXEC|WORKFLOW|ACCOUNT|COMPUTE)_[A-Z_]+)"', code))
assert read <= tunables, sorted(read - tunables)
defaults = dict(re.findall(r'\$\{([A-Z_]+):-([^}]*)\}', compose_text))
expected = {'FUNRUN_REPLAY_CONCURRENT': '2', 'FUNRUN_REPLAY_GLOBAL': '3',
            'FUNRUN_REPLAY_PARALLEL': '2', 'FUNRUN_REPLAY_MAX_WINDOW_MS': '86400000',
            'FUNRUN_REPLAY_ALL_TOKENS_WINDOW_MS': '3600000', 'FUNRUN_REPLAY_MAX_MINTS': '100',
            'FUNRUN_REPLAY_CPU_MS': '600000', 'FUNRUN_REPLAY_READ_MB': '8192', 'FUNRUN_REPLAY_MAX_DELIVERIES': '250000',
            'FUNRUN_REPLAY_MAX_EVENTS': '10000000',
            'FUNRUN_REPLAY_SOURCE_WAIT_MS': '1800000',
            'FUNRUN_EXPORT_GLOBAL': '4', 'FUNRUN_EXPORT_MAX_HOURS': '48',
            'FUNRUN_EXPORT_MAX_MB': '64', 'FUNRUN_EXEC_EVENT_INPUT_KB': '128', 'FUNRUN_EXPORT_READ_MS': '8000',
            'FUNRUN_REPLAY_MAX_DURATION_MS': '1800000', 'FUNRUN_REPLAY_FEED_MB': '16',
            'FUNRUN_REPLAY_FEED_ACCOUNT_MB': '32', 'FUNRUN_REPLAY_FEED_WAIT_MS': '120000',
            'FUNRUN_SANDBOX_HOLD_MS': '120000', 'FUNRUN_ACCOUNT_OPS_PER_SEC': '2000',
            'FUNRUN_SANDBOX_RECYCLE_PERCENT': '50', 'FUNRUN_SANDBOX_TRIM_PERCENT': '75',
            'FUNRUN_SANDBOX_SHED_PERCENT': '95', 'FUNRUN_MAX_PROGRAMS': '32',
            'FUNRUN_STORAGE_DISK_CAP_GB': '50', 'FUNRUN_STORAGE_DURABLE_RESERVE_GB': '5',
            'FUNRUN_STORAGE_ACCOUNT_IO_MBPS': '64', 'FUNRUN_STORAGE_HTTP_PER_ACCOUNT': '4',
            'FUNRUN_STORAGE_HTTP_GLOBAL': '32', 'FUNRUN_STORAGE_HTTP_MIN_KBPS': '64',
            'FUNRUN_EXEC_COMPUTE_MS': '300000', 'FUNRUN_EXPORT_COMPUTE_GLOBAL': '1',
            'FUNRUN_COMPUTE_DAILY_S': '0',
            'FUNRUN_EXEC_READ_WAIT_MS': '840000', 'FUNRUN_EXEC_READ_CALL_WAIT_MS': '120000',
            'FUNRUN_READ_LIMIT_MODE': 'strict',
            'FUNRUN_METER_EXEC_READ_MB': '16384', 'FUNRUN_METER_EXEC_READ_MS': '300000',
            'FUNRUN_METER_WORKFLOW_READ_MB': '65536', 'FUNRUN_METER_WORKFLOW_READ_MS': '1800000'}
assert {k: defaults[k] for k in expected} == expected, defaults
assert not runtime.get('ports')
assert runtime['read_only'] and runtime['cap_drop'] == ['ALL']
assert 'no-new-privileges:true' in runtime['security_opt']
# Custom AppArmor profile (docker-default + userns), never unconfined.
assert 'apparmor=funrun' in runtime['security_opt'] and 'apparmor=unconfined' not in runtime['security_opt']
assert (root / 'deploy/apparmor/funrun').read_text().count('profile funrun ') == 1
assert runtime['environment'].get('FUNRUN_ALLOW_WEAK_ISOLATION') in (None, '0')
assert runtime['environment']['FUNRUN_VERSION'] == 'abc1234'
assert runtime['networks'].keys() == {'backend'} and funrun_config['networks']['backend']['external']
assert '127.0.0.1:8790/health/live' in ' '.join(runtime['healthcheck']['test'])
# THP2 is the token-api volume, read-only here (thp2-live stays the only writer).
thp2 = [mount for mount in runtime['volumes'] if mount['source'] == 'thp2-data']
assert len(thp2) == 1 and thp2[0]['read_only']
# funrun reads the WAL index without writing its -shm (untrusted sandboxes): no index mount.
assert not any(m.get('volume', {}).get('subpath') == 'thp2/index' for m in runtime['volumes'])
assert funrun_config['volumes']['thp2-data']['external']
# User storage lives on the writable funrun data volume (the root fs is read-only).
storage_dir = runtime['environment']['FUNRUN_STORAGE_DIR']
data = [mount for mount in runtime['volumes'] if mount['source'] == 'funrun-data']
assert len(data) == 1 and not data[0].get('read_only') and storage_dir.startswith(data[0]['target'] + '/')
# --- Capacity rules of the funrun compose defaults (docs/DEPLOY.md, « Capacité »).
def size_bytes(value):
    units = {'k': 1 << 10, 'm': 1 << 20, 'g': 1 << 30}
    value = value.strip().lower().removesuffix('b')
    return int(float(value[:-1]) * units[value[-1]]) if value[-1] in units else int(value)
sandboxes = int(defaults['FUNRUN_MAX_SANDBOXES'])
sandbox_rss = int(defaults['FUNRUN_SANDBOX_RSS_BYTES'])
mem_limit = size_bytes(defaults['FUNRUN_MEM_LIMIT'])
assert int(runtime['mem_limit']) == mem_limit == int(runtime['memswap_limit']), runtime['mem_limit']
# The live index tmpfs is charged to the container's memory cgroup.
live_tmpfs = next(size_bytes(t.split('size=')[1].split(',')[0]) for t in runtime['tmpfs'] if t.startswith('/run/funrun-live:'))
# Every tmpfs, plus what funrun keeps for itself (isolation::ORCHESTRATOR_MEMORY_BYTES):
# the rule funrun checks at start against its cgroup's memory.max.
tmpfs_total = sum(size_bytes(t.split('size=')[1].split(',')[0]) for t in runtime['tmpfs'])
orchestrator = int(re.search(r'ORCHESTRATOR_MEMORY_BYTES: u64 = (\d+) << 20',
                             (root / 'crates/funrun/src/isolation.rs').read_text()).group(1)) << 20
assert sandboxes * sandbox_rss + tmpfs_total + orchestrator <= mem_limit, (
    f'FUNRUN_MAX_SANDBOXES x FUNRUN_SANDBOX_RSS_BYTES + tmpfs + orchestrator ({sandboxes} x {sandbox_rss} + '
    f'{tmpfs_total} + {orchestrator}) exceeds FUNRUN_MEM_LIMIT ({mem_limit})')
assert live_tmpfs <= tmpfs_total
# The orchestrator is the last the kernel kills (sandboxes raise theirs to 1000).
assert int(runtime['oom_score_adj']) <= -500, runtime.get('oom_score_adj')
# Storage requests never take every connection, durable keeps its reserve.
assert int(defaults['FUNRUN_STORAGE_HTTP_GLOBAL']) < 64
assert int(defaults['FUNRUN_STORAGE_DURABLE_RESERVE_GB']) < int(defaults['FUNRUN_STORAGE_DISK_CAP_GB'])
assert int(defaults['FUNRUN_REPLAY_FEED_MB']) <= int(defaults['FUNRUN_REPLAY_FEED_ACCOUNT_MB'])
heap = int(defaults['FUNRUN_EXEC_HEAP_MB']) << 20
assert heap < sandbox_rss
assert int(defaults['FUNRUN_REPLAY_PARALLEL']) < int(defaults['FUNRUN_ACCOUNT_PARALLEL'])
assert int(runtime['pids_limit']) >= sandboxes * (int(defaults['FUNRUN_ACCOUNT_PARALLEL']) + 4)
# Disk budget of the host (docs/RELEASE_GUIDE.md, « Budget disque ») : THP2 at its
# worst (migration peak at 30 days, or 60 days with backups and a margin) plus the
# user storage cap stay within 200 GB, so the cap is at most 85 GB.
DISK_BUDGET_GB, THP2_MIGRATION_PEAK_GB, THP2_60_DAYS_GB = 200, 90, 115
cap_gb = int(defaults['FUNRUN_STORAGE_DISK_CAP_GB'])
assert max(THP2_MIGRATION_PEAK_GB, THP2_60_DAYS_GB) + cap_gb <= DISK_BUDGET_GB, cap_gb
# The gateway's largest upload equals funrun's largest object.
runtime_exs = (root / 'gateway/config/runtime.exs').read_text()
gateway_max = re.search(r'"FUNCTIONS_STORAGE_MAX_MB",\s*"(\d+)"', runtime_exs).group(1)
assert gateway_max == defaults['FUNRUN_STORAGE_MAX_OBJECT_MB'], (gateway_max, defaults['FUNRUN_STORAGE_MAX_OBJECT_MB'])

# --- Every variable a service reads is documented for the operator: funrun and
# rust composes, funrun's code, the gateway's runtime config and Convex.
docs = '\n'.join((root / f).read_text() for f in ['docs/DEPLOY.md', 'docs/RELEASE_GUIDE.md', 'docs/FUNRUN_V2.md', 'deploy/contabo.env.example'])
rust_text = (root / 'deploy/rust.compose.yml').read_text()
variables = set(re.findall(r'\$\{([A-Z][A-Z0-9_]+)', compose_text + rust_text))
variables |= set(re.findall(r'"(FUNRUN_[A-Z0-9_]+)"', code))
variables |= set(re.findall(r'(?:fetch\.|get_env|fetch_env!?)\(\s*"([A-Z][A-Z0-9_]+)"', runtime_exs))
for f in (root / 'dashboard/convex').rglob('*.ts'):
    if '_generated' not in f.parts:
        variables |= set(re.findall(r'process\.env\.([A-Z][A-Z0-9_]+)', f.read_text()))
# Set by the image or the compose itself, never by the operator.
internal = {'PORT', 'FUNRUN_VERSION', 'FUNRUN_DB', 'FUNRUN_RUN_DIR', 'FUNRUN_SANDBOX_BIN', 'FUNRUN_LIVE_INDEX_BIN',
            'FUNRUN_THP2_DIR', 'FUNRUN_LIVE_INDEX_DIR', 'CONVEX_SITE_URL'}
undocumented = sorted(v for v in variables - internal if not re.search(r'\b' + v + r'\b', docs))
assert not undocumented, f'variables missing from docs/DEPLOY.md, docs/RELEASE_GUIDE.md and docs/FUNRUN_V2.md: {undocumented}'
print('Deployment configuration checks passed')
