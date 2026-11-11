"""Custom pumpswap pools: is the token mismatch of row k the token-side fee of row k-1?
mis_k = R_k - R_{k-1} - d_k  (d = signed token delta of the row, + for sell/add)."""
import json, sys, collections
from decimal import Decimal as D
by = collections.defaultdict(list); meta = {}
for l in open(sys.argv[1]):
    r = json.loads(l, parse_float=D)
    if 'poolId' not in r or 'tokensInPool' not in r: continue
    b = r.get('breakdown') or []
    s = D(10) ** r.get('decimals', 6)
    ops = [(o.get('action', r['action']), int(o.get('tokenAmount', r.get('tokenAmount')) * s)) for o in b]
    by[r['poolId']].append((r['block'], r.get('_liveLine') or 0, int(r['tokensInPool'] * s), ops, r['action']))
    meta.setdefault(r['poolId'], (r.get('poolCreatedBy'), r.get('quoteMint'), r.get('poolFeeRate')))
def ceil(a, b): return -(-a // b)
C = collections.Counter(); ex = collections.defaultdict(list)
def add(k, e=None):
    C[k] += 1
    if e and len(ex[k]) < 3: ex[k].append(e)
for pid, v in by.items():
    kind, q, fee = meta[pid]
    if kind != 'custom': continue
    qk = 'SOL' if q.startswith('So111') else 'other'
    v.sort(key=lambda x: (x[0], x[1]))
    for a, p, c in zip(v, v[1:], v[2:]):
        if len(c[3]) != 1 or len(p[3]) != 1: add((qk, 'multi/none')); continue
        def d(x): return sum(-t if ac in ('buy', 'remove') else t for ac, t in x[3])
        mis = c[2] - p[2] - d(c)
        if mis == 0: add((qk, 'chain ok')); continue
        pa, X = p[3][0]
        if pa == 'buy':
            cands = {'ceil25': ceil(X * 25, 10000), 'floor25': X * 25 // 10000}
        elif pa == 'sell':
            # X = Y + lp + proto, Y = amount before fees; proto never reaches the vault
            Y = X * 10000 // 10030
            cands = {}
            for y in range(Y - 3, Y + 4):
                lp, pr = ceil(y * 25, 10000), ceil(y * 5, 10000)
                if y + lp + pr == X: cands['-ceil5(y)'] = -pr
            cands['-X*5/10030'] = -round(X * 5 / 10030)
        else:
            add((qk, 'prev', pa)); continue
        hit = [k for k, val in cands.items() if val == mis]
        if hit: add((qk, 'mis == fee(prev)', pa, hit[0]))
        elif any(abs(val - mis) <= 2 for val in cands.values()): add((qk, 'mis ~ fee(prev) +-2 raw', pa))
        else:
            # same-slot or tiny: record
            add((qk, 'other', pa, 'same_slot' if c[0] == p[0] else 'diff_slot'), (pid[:8], c[0], c[1], X, mis, cands))
for k in sorted(C, key=lambda k: -C[k]): print(C[k], k, ex.get(k, '')[:2])
