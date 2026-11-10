import json, sys, collections, itertools
from decimal import Decimal as D
by = collections.defaultdict(list)
for l in open(sys.argv[1]):
    r = json.loads(l, parse_float=D)
    if r.get('pool') != 'pump-amm' or 'poolId' not in r or 'tokensInPool' not in r: continue
    b = r.get('breakdown') or []
    dT = D(0); n = 0
    for o in b:
        a = o.get('action', r['action']); t = o.get('tokenAmount', r.get('tokenAmount'))
        if a in ('buy', 'remove'): dT -= t; n += 1
        elif a in ('sell', 'add'): dT += t; n += 1
    by[r['poolId']].append((r['block'], r.get('_archiveLine', r.get('_liveLine')) or 0, r['tokensInPool'], dT, n, r.get('poolCreatedBy'), r['action'], r.get('mint'), r.get('quoteMint')))
C = collections.Counter()
for pid, v in by.items():
    v.sort()
    kind = v[0][5]
    # per pool: chain rate
    ok = sum(1 for p, c in zip(v, v[1:]) if p[2] + c[3] == c[2])
    C[(kind, 'pairs')] += len(v) - 1; C[(kind, 'ok')] += ok
    # same-slot permutation: does some order of the slot's rows chain from the previous state?
    i = 0
    while i < len(v):
        j = i
        while j < len(v) and v[j][0] == v[i][0]: j += 1
        g = v[i:j]
        if i > 0 and len(g) > 1 and len(g) <= 6:
            prev = v[i - 1][2]
            fine = lambda o: all((o[k - 1][2] if k else prev) + o[k][3] == o[k][2] for k in range(len(o)))
            if not fine(g):
                C[(kind, 'slot groups broken')] += 1
                if any(fine(o) for o in itertools.permutations(g)): C[(kind, 'slot groups fixed by reorder')] += 1
        i = j
    if kind == 'custom' and len(v) > 2:
        # token-side fee: ratio of the mismatch to the amount
        for p, c in zip(v, v[1:]):
            if c[4] == 1 and c[3] != 0 and p[2] + c[3] != c[2]:
                C[('custom', 'mismatch/amount', str(((c[2] - p[2] - c[3]) / abs(c[3])).quantize(D('0.001'))), c[6])] += 1
for k, n in sorted(C.items(), key=lambda x: -x[1])[:40]: print(n, k)
