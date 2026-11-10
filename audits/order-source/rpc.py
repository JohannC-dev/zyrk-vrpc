import json, sys, time, gzip, urllib.request, urllib.error
def call(url, method, params, enc=True, timeout=60):
    body = json.dumps({"jsonrpc":"2.0","id":1,"method":method,"params":params}).encode()
    h = {"Content-Type":"application/json","User-Agent":"order-research/0.1"}
    if enc: h["Accept-Encoding"]="gzip"
    req = urllib.request.Request(url, body, h)
    t=time.time()
    for attempt in range(8):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw=r.read(); ce=r.headers.get("Content-Encoding")
            break
        except urllib.error.HTTPError as e:
            if e.code not in (429,503,502,504) or attempt==7: raise
            ra=e.headers.get("Retry-After"); w=float(ra) if ra and ra.isdigit() else 2*(attempt+1)
            sys.stderr.write(f"{url[:40]} {e.code}, wait {w}s\n"); time.sleep(w); t=time.time()
    dt=time.time()-t
    data = gzip.decompress(raw) if ce=="gzip" else raw
    return json.loads(data), len(raw), len(data), ce, dt
if __name__=="__main__":
    url=sys.argv[1]; m=sys.argv[2]; p=json.loads(sys.argv[3])
    v,w,d,ce,dt=call(url,m,p)
    print(json.dumps({"wire":w,"decoded":d,"enc":ce,"s":round(dt,3)}))
    print(json.dumps(v)[:600])
