import sqlite3, random, sys
random.seed(7)
d = sys.argv[1]
c = sqlite3.connect(f'file:{d}/index.sqlite?mode=ro', uri=True, timeout=60)
A = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58(b):
    n = int.from_bytes(b, 'big'); s = ''
    while n: n, r = divmod(n, 58); s = A[r] + s
    return '1' * (len(b) - len(b.lstrip(b'\0'))) + s
addrs = open(f'{d}/addrs.bin', 'rb')
def addr(i):
    addrs.seek(i * 32); return b58(addrs.read(32))
rows = c.execute('select wallet, count(*) from wallet_trades group by wallet').fetchall()
rows.sort(key=lambda r: -r[1])
n = len(rows)
pick = set(r[0] for r in rows[:5])
for q in [0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 0.9]:
    pick.add(rows[int(n * q)][0])
pick.update(r[0] for r in random.sample(rows, 10))
skip = c.execute('select wallet, count(*) from wallet_trades where side=2 group by wallet order by 2 desc limit 400').fetchall()
pick.update(r[0] for r in random.sample(skip, min(5, len(skip))))
pick.update(r[0] for r in skip[:2])
neg = c.execute('select distinct wallet from wallet_trades where line<0 limit 3').fetchall()
pick.update(r[0] for r in neg)
out = [addr(w) for w in sorted(pick)]
out += ['haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq', '5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m', '11111111111111111111111111111111']
print('\n'.join(dict.fromkeys(out)))
print(n, len(skip), len(neg), file=sys.stderr)
