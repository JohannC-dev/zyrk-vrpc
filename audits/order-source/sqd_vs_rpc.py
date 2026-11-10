# Compare tx index + signature of Pump txs: SQD finalized-stream vs RPC getBlock(signatures).
import json, sys, time, urllib.request
sys.path.insert(0, sys.argv[0].rsplit('/',1)[0])
from rpc import call
rpc=sys.argv[1]; frm=int(sys.argv[2]); to=int(sys.argv[3])
PF="6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"; PS="pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
q={"type":"solana","fromBlock":frm,"toBlock":to,"includeAllBlocks":True,
   "fields":{"block":{"number":True,"hash":True,"timestamp":True},"transaction":{"transactionIndex":True,"signatures":True}},
   "transactions":[{"mentionsAccount":[PF,PS]}]}
req=urllib.request.Request("https://portal.sqd.dev/datasets/solana-mainnet/finalized-stream",json.dumps(q).encode(),
    {"Content-Type":"application/json","User-Agent":"order-research/0.1"})
for i in range(6):
    try:
        with urllib.request.urlopen(req,timeout=120) as r: body=r.read().decode(); break
    except urllib.error.HTTPError as e:
        print("sqd",e.code); time.sleep(10)
blocks={}
for line in body.splitlines():
    if line.strip():
        b=json.loads(line); blocks[b["header"]["number"]]=b
res={"blocks":0,"pump_txs_sqd":0,"same":0,"diff":0,"time_same":0}
for slot,b in sorted(blocks.items()):
    v,w,d,ce,dt=call(rpc,"getBlock",[slot,{"transactionDetails":"signatures","rewards":False,"maxSupportedTransactionVersion":1,"commitment":"finalized"}])
    r=v.get("result"); 
    if not r: print(slot,v.get("error")); continue
    sigs=r["signatures"]; res["blocks"]+=1
    res["time_same"]+= int(r["blockTime"]==b["header"]["timestamp"])
    for t in b.get("transactions",[]):
        res["pump_txs_sqd"]+=1
        i=t["transactionIndex"]
        if i<len(sigs) and sigs[i]==t["signatures"][0]: res["same"]+=1
        else: res["diff"]+=1
    time.sleep(0.5)
print(json.dumps(res))
