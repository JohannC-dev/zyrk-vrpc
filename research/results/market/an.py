import json, sys, collections
from decimal import Decimal as D, getcontext
getcontext().prec = 60
KEEP = ['action','pool','poolId','mint','quoteMint','block','_liveLine','_archiveLine','tokensInPool','quoteInPool',
        'vTokensInBondingCurve','vQuoteInBondingCurve','virtualTokensInPool','virtualQuoteInPool','poolFeeRate',
        'solRouteFeeRate','holderRewardsRate','cashbackEnabled','mayhemMode','txSigner','poolCreatedBy','quoteDecimals','decimals','priorityFee','creatorFeeAddress']
by = collections.defaultdict(list); C = collections.Counter(); ex = collections.defaultdict(list)
def add(k, e=None):
    C[k] += 1
    if e is not None and len(ex[k]) < 2: ex[k].append(e)
prio = collections.Counter()
for l in open(sys.argv[1]):
    r = json.loads(l, parse_float=D)
    x = {k: r[k] for k in KEEP if k in r}
    x['line'] = r.get('_archiveLine', r.get('_liveLine'))
    b = r.get('breakdown') or []
    x['ops'] = [(o.get('action', r.get('action')), o.get('tokenAmount', r.get('tokenAmount')), o.get('quoteAmount', r.get('quoteAmount')), o.get('trader', r.get('txSigner'))) for o in b]
    if r.get('action') in ('buy','sell'):
        tr = [o[3] for o in x['ops']]
        add(('signer==trader', all(t == r.get('txSigner') for t in tr)))
        prio[str(r.get('priorityFee'))] += 1
    if 'poolId' in r: by[r['poolId']].append(x)
def deltas(c):
    dT = dQ = D(0); n = 0
    for a, t, q, _ in c['ops']:
        if a == 'buy': dT -= t; dQ += q; n += 1
        elif a == 'sell': dT += t; dQ -= q; n += 1
        elif a == 'add': dT += t; dQ += q; n += 1
        elif a == 'remove': dT -= t; dQ -= q; n += 1
    return dT, dQ, n
for pid, v in by.items():
    v.sort(key=lambda x: (x['block'], x['line'] or 0))
    P = v[0]['pool']
    for p, c in zip(v, v[1:]):
        if 'tokensInPool' not in p or 'tokensInPool' not in c: add((P, 'no reserves')); continue
        dT, dQ, n = deltas(c)
        after = p['tokensInPool'] + dT == c['tokensInPool']
        k = (P, 'pair', c['action'])
        if after: add(k + ('after_ok',)); continue
        # before hypothesis: c.before = p.before + p.delta
        pdT = deltas(p)[0]
        if p['tokensInPool'] + pdT == c['tokensInPool']: add(k + ('before_ok',)); continue
        if n > 1: add(k + ('break', 'multi_op')); continue
        if c['block'] == p['block']: add(k + ('break', 'same_slot'), (pid[:8], c['block'], c['line'])); continue
        if c['action'] not in ('buy', 'sell'): add(k + ('break', 'event:' + c['action'])); continue
        add(k + ('break', 'other'), (pid[:8], c['block'], c['line'], str(p['tokensInPool']), str(dT), str(c['tokensInPool'])))
    # quote reserve chain on single buy/sell (fees in pool?)
    for p, c in zip(v, v[1:]):
        if c['action'] not in ('buy','sell') or 'quoteInPool' not in p or 'quoteInPool' not in c: continue
        dT, dQ, n = deltas(c)
        if n != 1 or p['tokensInPool'] + dT != c['tokensInPool'] or dQ == 0: continue
        real = c['quoteInPool'] - p['quoteInPool']
        ratio = (real / dQ).quantize(D('0.0001'))
        add((P, 'quote_delta/quoteAmount', c['action'], str(ratio)))
        f = c.get('poolFeeRate')
        if P == 'pump':
            X, Y = p.get('vQuoteInBondingCurve'), p.get('vTokensInBondingCurve')
        else:
            X, Y = p['quoteInPool'] + p.get('virtualQuoteInPool', 0), p['tokensInPool']
        if X is None: continue
        t = abs(dT); q = abs(dQ)
        if c['action'] == 'buy': fee = q / (X * t / (Y - t)) - 1
        else: fee = 1 - q / (X * t / (Y + t))
        cat = '~0' if abs(fee) < D('0.00005') else '~poolFeeRate' if f is not None and abs(fee - f) < D('0.00005') else '~solRouteFeeRate' if abs(fee - c.get('solRouteFeeRate', 99)) < D('0.00005') else 'other'
        add((P, 'implied_fee', c['action'], cat), (pid[:8], str(f), str(fee)[:8], str(c.get('solRouteFeeRate')), c.get('poolCreatedBy')))
for k in sorted(C, key=lambda k: (str(k[0]), -C[k])):
    if k[1] == 'quote_delta/quoteAmount' and C[k] < 200: continue
    print(C[k], k, ex.get(k, []))
print('priority distinct', len(prio), prio.most_common(5))
