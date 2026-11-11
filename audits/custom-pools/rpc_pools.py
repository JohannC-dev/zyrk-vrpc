"""getAccountInfo for sample PumpSwap pools (base64, decode base/quote mint) and their mints (jsonParsed)."""
import json, sys, time, base64, urllib.request
RPC = 'https://api.mainnet-beta.solana.com'
B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58(b):
    n = int.from_bytes(b, 'big'); s = ''
    while n: n, r = divmod(n, 58); s = B58[r] + s
    return '1' * (len(b) - len(b.lstrip(b'\0'))) + s
def call(method, params):
    q = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    for a in range(5):
        try:
            r = json.loads(urllib.request.urlopen(urllib.request.Request(RPC, data=q, headers={'content-type': 'application/json', 'user-agent': 'token-history/0.1'}), timeout=30).read())
            time.sleep(0.7)
            if 'result' in r: return r['result']
            print(r, file=sys.stderr)
        except Exception as e: print(e, file=sys.stderr)
        time.sleep(3)
samples = json.load(open(sys.argv[1])); out = []
for s in samples:
    acc = call('getAccountInfo', [s['pool'], {'encoding': 'base64'}])['value']
    d = base64.b64decode(acc['data'][0])
    # pump_amm Pool: disc 8, bump u8, index u16, creator, base_mint, quote_mint, lp_mint, base vault, quote vault
    o = 11
    creator, base, quote, lp, bv, qv = (b58(d[o + 32 * i: o + 32 * (i + 1)]) for i in range(6))
    m = call('getAccountInfo', [s['mint'], {'encoding': 'jsonParsed'}])['value']
    info = m['data']['parsed']['info'] if isinstance(m['data'], dict) else {}
    exts = {e['extension']: e.get('state') for e in info.get('extensions', [])}
    exts.pop('tokenMetadata', None)  # name/uri only, keep the file small
    out.append(dict(s, ratios=None, chain_rate=round(s['ok'] / s['pairs'], 4), pool_owner=acc['owner'], onchain_base_mint=base, onchain_quote_mint=quote,
                    token_is_onchain=('base' if base == s['mint'] else 'quote' if quote == s['mint'] else '?'),
                    pool_base_vault=bv, pool_quote_vault=qv, mint_owner=m['owner'], mint_extensions=exts))
    print(s['group'], s['pool'][:8], out[-1]['token_is_onchain'], m['owner'][:6], list(exts), out[-1]['chain_rate'])
for o in out: o.pop('ratios')
json.dump(out, open(sys.argv[2], 'w'), indent=1)
