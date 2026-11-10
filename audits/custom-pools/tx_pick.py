"""Pick consecutive single-op trades of one custom pool in hour 15, find their signatures with getBlock
(successful transactions that reference the pool), then getTransaction and compare the pool token vault."""
import json, sys, time, subprocess, urllib.request
from decimal import Decimal as D
POOL = sys.argv[1]; RPC = 'https://api.mainnet-beta.solana.com'
B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58d(s):
    n = 0
    for ch in s: n = n * 58 + B58.index(ch)
    b = n.to_bytes((n.bit_length() + 7) // 8, 'big')
    return b'\0' * (len(s) - len(s.lstrip('1'))) + b
pk = b58d(POOL)
v = [json.loads(l, parse_float=D) for l in open('pools/h15_custom.jsonl') if POOL in l]
v = [r for r in v if r['poolId'] == POOL]
v.sort(key=lambda r: (r['block'], r.get('_liveLine', 0)))
dec = v[0]['decimals']; s = D(10) ** dec
pick = []
for i in range(1, len(v) - 1):
    a, b, c = v[i - 1], v[i], v[i + 1]
    if len({a['block'], b['block'], c['block']}) == 3 and all(len(x['breakdown']) == 1 for x in (a, b, c)) and b['tokenAmount'] > 100000:
        pick = [a, b, c]
        if len(pick) and b['action'] == ('buy' if len(sys.argv) < 3 else sys.argv[2]): break
slots = {r['block'] for r in pick}
sig = {}
for slot in sorted(slots):
    q = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getBlock", "params": [slot, {"encoding": "json", "transactionDetails": "full", "rewards": False, "maxSupportedTransactionVersion": 1}]}).encode()
    blk = json.loads(urllib.request.urlopen(urllib.request.Request(RPC, data=q, headers={'content-type': 'application/json', 'user-agent': 'token-history/0.1'}), timeout=60).read())['result']
    time.sleep(1.5)
    for t in blk['transactions']:
        keys = t['transaction']['message']['accountKeys'] + t['meta'].get('loadedAddresses', {}).get('writable', []) + t['meta'].get('loadedAddresses', {}).get('readonly', [])
        if POOL in keys and t['meta']['err'] is None: sig.setdefault(slot, set()).add(t['transaction']['signatures'][0])
out = []
for r in pick:
    row = {k: str(r[k]) if isinstance(r[k], D) else r[k] for k in ('block', '_liveLine', 'action', 'tokenAmount', 'quoteAmount', 'tokensInPool', 'quoteInPool', 'txSigner')}
    row['signatures_in_slot'] = sorted(sig.get(r['block'], []))
    for sg in row['signatures_in_slot']:
        q = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getTransaction", "params": [sg, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}]}).encode()
        t = json.loads(urllib.request.urlopen(urllib.request.Request(RPC, data=q, headers={'content-type': 'application/json', 'user-agent': 'token-history/0.1'}), timeout=30).read())['result']
        time.sleep(1)
        m = t['meta']
        def bal(lst): return {(x['owner'], x['mint']): int(x['uiTokenAmount']['amount']) for x in lst}
        pre, post = bal(m['preTokenBalances']), bal(m['postTokenBalances'])
        k = (POOL, r['mint'])
        signer = t['transaction']['message']['accountKeys'][0]['pubkey']
        tk = [kk for kk in set(pre) | set(post) if kk[1] == r['mint'] and kk[0] != POOL]
        row.setdefault('tx', []).append(dict(signature=sg, signer=signer, pool_vault_pre=pre.get(k), pool_vault_post=post.get(k),
            pool_vault_delta=(post.get(k, 0) - pre.get(k, 0)),
            other_token_deltas={o: post.get((o, mm), 0) - pre.get((o, mm), 0) for o, mm in tk}))
    out.append(row)
json.dump(dict(pool=POOL, decimals=dec, mint=pick[0]['mint'], rows=out), sys.stdout, indent=1)
