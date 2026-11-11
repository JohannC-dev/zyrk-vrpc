# Cross-check SQD transaction indices with the public Solana RPC
# (getBlock, signatures only) on sampled slots of a saved SQD file.
import json,sys,random,time,urllib.request,subprocess
src=sys.argv[1]; n=int(sys.argv[2])
p=subprocess.Popen(['zstd','-dc',src],stdout=subprocess.PIPE)
blocks=[]
for i,l in enumerate(p.stdout):
    if i%400==7: blocks.append(json.loads(l))
p.kill()
random.seed(1); blocks=random.sample(blocks,min(n,len(blocks)))
ok=bad=txs=0; tmis=0
for b in blocks:
    slot=b['header']['number']
    q={"jsonrpc":"2.0","id":1,"method":"getBlock","params":[slot,{"encoding":"json","transactionDetails":"signatures","rewards":False,"maxSupportedTransactionVersion":0}]}
    for a in range(5):
        try:
            r=json.loads(urllib.request.urlopen(urllib.request.Request('https://api.mainnet-beta.solana.com',data=json.dumps(q).encode(),headers={'content-type':'application/json','user-agent':'token-history/0.1'}),timeout=30).read())
            if 'result' in r: break
        except Exception as e: pass
        time.sleep(3)
    sigs=r['result']['signatures']
    tmis+= r['result']['blockTime']!=b['header']['timestamp']
    for t in b.get('transactions',[]):
        txs+=1
        if t['transactionIndex']<len(sigs) and sigs[t['transactionIndex']]==t['signatures'][0]: ok+=1
        else: bad+=1
    time.sleep(1.2)
print(json.dumps({"slots":len(blocks),"sqd_transactions_checked":txs,"same_index_and_signature":ok,"different":bad,"block_time_differs":tmis}))
