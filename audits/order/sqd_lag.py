# Lag of the SQD Portal behind the chain: poll the finalized head for 40 s,
# note when each slot appears, then compare with the block times.
# Block times have 1 s resolution (the lag is +0..1 s).
import json, statistics, time, urllib.error, urllib.request

H = "https://portal.sqd.dev/datasets/solana-mainnet/"
UA = {"user-agent": "token-history/0.1", "content-type": "application/json"}


def get(p):
    return json.loads(urllib.request.urlopen(urllib.request.Request(H + p, headers=UA), timeout=10).read())


seen = {}
t_end = time.time() + 40
last = get("finalized-head")["number"]
while time.time() < t_end:
    try:
        n = get("finalized-head")["number"]
    except Exception:
        time.sleep(0.5)
        continue
    now = time.time()
    for s in range(last + 1, n + 1):
        seen[s] = now
    last = max(last, n)
    time.sleep(0.2)
lo, hi = min(seen), max(seen)
q = {"type": "solana", "fromBlock": lo, "toBlock": hi, "includeAllBlocks": True,
     "fields": {"block": {"number": True, "timestamp": True}}}
for attempt in range(10):
    try:
        body = urllib.request.urlopen(
            urllib.request.Request(H + "finalized-stream", data=json.dumps(q).encode(), headers=UA), timeout=60
        ).read().decode()
        break
    except urllib.error.HTTPError:
        time.sleep(5)
lags = []
for line in body.splitlines():
    b = json.loads(line)
    s = b["header"]["number"]
    if s in seen:
        lags.append(seen[s] - b["header"]["timestamp"])
lags.sort()
print(json.dumps({"blocks": len(lags), "lag_s_min": round(lags[0], 2), "p50": round(statistics.median(lags), 2),
                  "p90": round(lags[int(len(lags) * 0.9)], 2), "max": round(lags[-1], 2)}))
