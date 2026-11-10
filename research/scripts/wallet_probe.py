# Short read-only queries (one per hour): id of a wallet, its wallet_trades rows
# over [from_hour, to_hour), as JSON lines. argv: from_hour to_hour wallet
import sqlite3, sys, json
D = '/var/lib/docker/volumes/6u5xevgcihosduqswjogl2jl_thp2-data/_data/thp2/index.sqlite'
A = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58(s):
    n = 0
    for ch in s:
        n = n * 58 + A.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, 'big')
    return b'\0' * (len(s) - len(s.lstrip('1'))) + raw
c = sqlite3.connect(f'file:{D}?mode=ro', uri=True, timeout=5)
lo, hi, w = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
(wid,) = c.execute('select id from keys where addr=?', [b58(w)]).fetchone()
print(json.dumps({'wallet': w, 'id': wid}))
for h in range(lo, hi):
    rows = c.execute('select hour,line,op,ts,side,blk,pos from wallet_trades where wallet=? and hour=?', [wid, h]).fetchall()
    for r in rows:
        print(json.dumps(r))
