# For each keyless public endpoint: does getBlock(signatures) work on a recent and an old slot? bytes, time, gzip.
import json, sys, time
sys.path.insert(0, sys.argv[0].rsplit('/',1)[0])
from rpc import call
eps=sys.argv[1].split(','); recent=int(sys.argv[2]); old=int(sys.argv[3])
for ep in eps:
    row={"ep":ep}
    for name,slot in (("recent",recent),("old",old)):
        try:
            v,w,d,ce,dt=call(ep,"getBlock",[slot,{"transactionDetails":"signatures","rewards":False,"maxSupportedTransactionVersion":1,"commitment":"confirmed"}],timeout=30)
            r=v.get("result")
            row[name]= {"n":len(r["signatures"]),"wire":w,"enc":ce,"s":round(dt,2)} if r else {"err":str(v.get("error"))[:90]}
        except Exception as e:
            row[name]={"exc":str(e)[:90]}
        time.sleep(1)
    print(json.dumps(row))
