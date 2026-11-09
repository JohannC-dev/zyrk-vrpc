# Read-only export of the index rows of a slice of hours, as JSON lines
# (table, row). Short statements only. argv: from_hour to_hour wallet_id...
import sqlite3, sys, json, base64
D = '/var/lib/docker/volumes/6u5xevgcihosduqswjogl2jl_thp2-data/_data/thp2/index.sqlite'
c = sqlite3.connect(f'file:{D}?mode=ro', uri=True, timeout=5)
lo, hi = int(sys.argv[1]), int(sys.argv[2])
wallets = [int(x) for x in sys.argv[3:]]
def enc(v):
    return {'b': base64.b64encode(v).decode()} if isinstance(v, bytes) else v
def out(t, rows):
    for r in rows:
        print(json.dumps([t, [enc(v) for v in r]]))
out('meta', c.execute('select * from meta'))
out('gaps', c.execute('select * from gaps'))
out('hours', c.execute('select * from hours where hour>=? and hour<?', [lo, hi]))
out('blocks', c.execute('select * from blocks where hour>=? and hour<?', [lo, hi]))
out('wallet_trades_hours', c.execute('select * from wallet_trades_hours where hour>=? and hour<?', [lo, hi]))
for day in range(lo // 24, (hi - 1) // 24 + 1):
    out('token_days', c.execute('select * from token_days where day=?', [day]))
    for w in wallets:
        out('wallet_days', c.execute('select * from wallet_days where wallet=? and day=?', [w, day]))
for w in wallets:
    for h in range(lo, hi):
        out('wallet_trades', c.execute('select * from wallet_trades where wallet=? and hour=?', [w, h]))
