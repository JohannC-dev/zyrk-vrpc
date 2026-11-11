import json, sys, collections
from decimal import Decimal as D
by = collections.defaultdict(list)
meta = {}
for l in open(sys.argv[1]):
    r = json.loads(l, parse_float=D)
    if 'poolId' not in r or 'tokensInPool' not in r: continue
    b = r.get('breakdown') or []
    dT = D(0); n = 0
    for o in b:
        a = o.get('action', r['action']); t = o.get('tokenAmount', r.get('tokenAmount'))
        if a in ('buy', 'remove'): dT -= t; n += 1
        elif a in ('sell', 'add'): dT += t; n += 1
    by[r['poolId']].append((r['block'], r.get('_liveLine') or 0, r['tokensInPool'], dT, n, r['action'], r.get('quoteInPool')))
    ext = sorted((r.get('tokenExtensions') or {}).keys())
    meta.setdefault(r['poolId'], dict(kind=r.get('poolCreatedBy'), mint=r.get('mint'), quote=r.get('quoteMint'),
        prog=r.get('tokenProgram'), ext=ext, extv=r.get('tokenExtensions'), dec=r.get('decimals'), fee=str(r.get('poolFeeRate'))))
stats = {}
C = collections.Counter()
ratios = collections.defaultdict(collections.Counter)
for pid, v in by.items():
    v.sort()
    m = meta[pid]
    pairs = ok = 0; rs = []
    for p, c in zip(v, v[1:]):
        if c[4] != 1: continue
        pairs += 1
        if p[2] + c[3] == c[2]: ok += 1
        elif c[3] != 0:
            rs.append(((c[2] - p[2] - c[3]) / abs(c[3]), c[5]))
    stats[pid] = dict(m, rows=len(v), pairs=pairs, ok=ok, ratios=rs)
    key = (m['kind'], m['prog'], 'tf' if 'transferFeeConfig' in m['ext'] else '-', 'SOLq' if m['quote'] == 'So11111111111111111111111111111111111111112' else 'otherq')
    C[key + ('pools',)] += 1; C[key + ('pairs',)] += pairs; C[key + ('ok',)] += ok
for k in sorted(C): print(C[k], k)
json.dump({p: {k: (str(x) if not isinstance(x, (int, str, list, dict, type(None))) else x) for k, x in s.items() if k != 'ratios'} | {'ratios': [[str(a), b] for a, b in s['ratios'][:50]]} for p, s in stats.items()},
          open(sys.argv[2], 'w'), default=str)
