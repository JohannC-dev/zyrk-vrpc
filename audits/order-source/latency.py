# Delay between a slot appearing at "processed" and its getBlock(signatures) being served, per commitment.
import json, sys, time, statistics
sys.path.insert(0, sys.argv[0].rsplit('/',1)[0])
from rpc import call
ep=sys.argv[1]; n=int(sys.argv[2]); commitment=sys.argv[3]
res=[]; last=None; tracked=0
while tracked<n:
    v,*_=call(ep,"getSlot",[{"commitment":"processed"}]); s=v["result"]
    if last is None or s>last:
        t_seen=time.time(); last=s; tracked+=1
        while True:
            time.sleep(0.25)
            v,w,d,ce,dt=call(ep,"getBlock",[s,{"transactionDetails":"signatures","rewards":False,"maxSupportedTransactionVersion":1,"commitment":commitment}])
            r=v.get("result")
            if r: res.append({"slot":s,"after_seen":round(time.time()-t_seen,2),"after_blocktime":round(time.time()-r["blockTime"],2),"n":len(r["signatures"]),"wire":w}); break
            code=(v.get("error") or {}).get("code")
            if code in (-32007,-32009): res.append({"slot":s,"skipped":True}); break
            if time.time()-t_seen>30: res.append({"slot":s,"timeout":True}); break
        time.sleep(1.5)
    else: time.sleep(0.2)
ok=[r for r in res if "after_seen" in r]
print(json.dumps(res))
if ok:
    a=sorted(r["after_seen"] for r in ok); b=sorted(r["after_blocktime"] for r in ok)
    print(commitment, "after processed seen: p50",statistics.median(a),"max",a[-1],"| after blockTime: p50",statistics.median(b),"max",b[-1],"| avg wire",int(statistics.mean(r["wire"] for r in ok)),"avg txs",int(statistics.mean(r["n"] for r in ok)))
