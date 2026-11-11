import sqlite3, sys, time
t = time.time()
c = sqlite3.connect(sys.argv[1])
c.execute('PRAGMA cache_size=-1000000')
def uint(n, out):
    while n >= 128:
        out.append((n & 127) | 128); n >>= 7
    out.append(n)
rows = c.execute('SELECT wallet, hour, blk, min(side) FROM wallet_trades GROUP BY wallet, hour, blk ORDER BY wallet, hour, blk')
blobs = {}
for w, h, b, side in rows:
    key = (w, h // 24)
    out = blobs.setdefault(key, bytearray())
    uint(h % 24, out); uint(b, out); out.append(2 if side == 1 else 1)
c.execute('DELETE FROM wallet_days')
c.executemany('INSERT INTO wallet_days VALUES(?,?,?)', ((w, d, bytes(p)) for (w, d), p in sorted(blobs.items())))
c.commit()
print(len(blobs), time.time() - t)
