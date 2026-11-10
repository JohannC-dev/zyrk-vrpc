# Measure getBlock sizes for one slot in several detail modes.
import json, sys, time
sys.path.insert(0, sys.argv[0].rsplit('/',1)[0])
from rpc import call
url=sys.argv[1]; slot=int(sys.argv[2])
out={}
for mode in ["none","signatures","accounts"]:
    p=[slot,{"transactionDetails":mode,"rewards":False,"maxSupportedTransactionVersion":1,"commitment":"finalized"}]
    v,w,d,ce,dt=call(url,"getBlock",p)
    r=v.get("result") or {}
    n=len(r.get("signatures") or r.get("transactions") or [])
    out[mode]={"wire":w,"decoded":d,"enc":ce,"s":round(dt,2),"n":n,"blockTime":r.get("blockTime"),"keys":sorted(r.keys())}
    time.sleep(1.5)
print(json.dumps(out,indent=1))
