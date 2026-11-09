# Builds a local THP2 store from the exported slice (export_slice.py) and the
# copied hour files: same schema as prod, keys only for the exported mints and
# wallets (ids are offsets in addrs.bin). argv: store_dir slice.jsonl.zst
import sqlite3, sys, json, base64, subprocess, os
d, src = sys.argv[1], sys.argv[2]
sys.path.insert(0, os.path.dirname(__file__))
SCHEMA = open(os.path.join(os.path.dirname(__file__), '..', '..', 'src', 'thp2.rs')).read()
schema = SCHEMA.split('pub const SCHEMA: &str = "')[1].split('";')[0]
wt = open(os.path.join(os.path.dirname(__file__), '..', '..', 'src', 'wallet_trades.rs')).read()
wt_schema = wt.split('pub const SCHEMA: &str = "')[1].split('";')[0]
p = os.path.join(d, 'index.sqlite')
if os.path.exists(p):
    os.remove(p)
c = sqlite3.connect(p)
c.executescript(schema)
c.executescript('CREATE TABLE gaps(from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, reason TEXT NOT NULL);')
c.executescript('CREATE INDEX IF NOT EXISTS token_days_day ON token_days(day);')
c.executescript(wt_schema)
ids = set()
raw = subprocess.run(['zstdcat', src], capture_output=True, check=True).stdout.decode()
for line in raw.splitlines():
    t, r = json.loads(line)
    r = [base64.b64decode(v['b']) if isinstance(v, dict) else v for v in r]
    c.execute(f'insert into {t} values({",".join("?" * len(r))})', r)
    if t in ('token_days', 'wallet_days'):
        ids.add(r[0])
    if t == 'wallet_trades':
        ids.add(r[0])
addrs = open(os.path.join(d, 'addrs.bin'), 'rb')
for i in ids:
    addrs.seek(i * 32)
    c.execute('insert or ignore into keys values(?,?)', [addrs.read(32), i])
# wallet_trades_wallets for the exported wallets
c.execute('insert or ignore into wallet_trades_wallets select distinct hour,wallet from wallet_trades')
# hours without signatures locally (sigs.bin not copied)
c.execute('update hours set sig_bytes=0')
c.commit()
print(len(ids), 'keys')
