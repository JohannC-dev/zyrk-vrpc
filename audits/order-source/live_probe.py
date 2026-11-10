"""Live probe: PumpAPI WebSocket rows (signature, slot) joined to the real
on-chain order from RPC getBlock(transactionDetails=signatures), finalized.

Measures, for a short window:
  - share of Pump.fun / PumpSwap rows whose signature is found in its slot's
    block (=> transaction index known), and how long after the row arrives;
  - rows from slots that are never finalized (skipped / abandoned fork);
  - rows whose transaction failed on chain (getSignatureStatuses);
  - bytes and requests spent on the RPC side, per endpoint.

Standard library only. Usage:
  python3 -I live_probe.py SECONDS OUT.json [RPC_URL,RPC_URL,...]
"""
import base64, hashlib, json, os, queue, random, socket, ssl, struct, sys, threading, time
import gzip, urllib.request, urllib.error

PUMP_POOLS = {"pump", "pump-amm"}
DEFAULT_RPCS = [
    "https://api.mainnet-beta.solana.com",
    "https://api.mainnet.solana.com",
    "https://public.rpc.solanavibestation.com",
    "https://solana-rpc.publicnode.com",
    "https://solana-mainnet.gateway.tatum.io",
]
UA = "order-research/0.1"


# ---- minimal WebSocket client (RFC 6455, client side) ----------------------
class WS:
    def __init__(self, host, path="/", port=443):
        raw = socket.create_connection((host, port), timeout=30)
        self.s = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n"
               f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
               f"Sec-WebSocket-Version: 13\r\nUser-Agent: {UA}\r\n\r\n")
        self.s.sendall(req.encode())
        head = b""
        while b"\r\n\r\n" not in head:
            c = self.s.recv(4096)
            if not c:
                raise IOError("handshake closed")
            head += c
        head, self.buf = head.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n", 1)[0]:
            raise IOError(head[:200])
        acc = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        if acc not in head:
            raise IOError("bad accept")
        self.bytes = 0

    def _read(self, n):
        while len(self.buf) < n:
            c = self.s.recv(1 << 16)
            if not c:
                raise IOError("closed")
            self.bytes += len(c)
            self.buf += c
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _send(self, op, payload=b""):
        mask = os.urandom(4)
        hdr = bytes([0x80 | op])
        n = len(payload)
        if n < 126:
            hdr += bytes([0x80 | n])
        elif n < 65536:
            hdr += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            hdr += bytes([0x80 | 127]) + struct.pack(">Q", n)
        self.s.sendall(hdr + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def recv(self):
        msg = b""
        while True:
            b0, b1 = self._read(2)
            op, n = b0 & 0x0F, b1 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if b1 & 0x80 else None
            data = self._read(n)
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if op == 9:
                self._send(10, data)
                continue
            if op == 10:
                continue
            if op == 8:
                raise IOError("server closed")
            msg += data
            if b0 & 0x80:
                return msg


# ---- RPC -------------------------------------------------------------------
class Rpc:
    def __init__(self, urls):
        self.urls = urls
        self.stats = {u: {"req": 0, "ok": 0, "limited": 0, "err": 0, "wire": 0} for u in urls}
        self.cool = {u: 0.0 for u in urls}

    def call(self, method, params, timeout=30):
        """One call on the next endpoint not cooling down; None on failure."""
        for _ in range(len(self.urls) * 2):
            now = time.time()
            live = [u for u in self.urls if self.cool[u] <= now]
            if not live:
                time.sleep(0.2)
                continue
            u = random.choice(live)
            st = self.stats[u]
            st["req"] += 1
            body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
            req = urllib.request.Request(u, body, {"Content-Type": "application/json",
                                                   "Accept-Encoding": "gzip", "User-Agent": UA})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    raw = r.read()
                    enc = r.headers.get("Content-Encoding")
                st["wire"] += len(raw)
                v = json.loads(gzip.decompress(raw) if enc == "gzip" else raw)
                st["ok"] += 1
                return v
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    st["limited"] += 1
                    self.cool[u] = time.time() + 5
                else:
                    st["err"] += 1
                    self.cool[u] = time.time() + 2
            except Exception:
                st["err"] += 1
                self.cool[u] = time.time() + 2
        return None


def main():
    secs = float(sys.argv[1])
    out_path = sys.argv[2]
    urls = sys.argv[3].split(",") if len(sys.argv) > 3 else DEFAULT_RPCS
    rpc = Rpc(urls)
    rows = []            # (recv_time, slot, signature, pool, action)
    slots_first = {}     # slot -> first row receive time
    lock = threading.Lock()
    stop = threading.Event()
    ws_stats = {"msgs": 0, "pump_rows": 0, "bytes": 0, "no_sig": 0}

    def reader():
        ws = WS("stream.pumpapi.io")
        t_end = time.time() + secs
        while time.time() < t_end:
            m = ws.recv()
            ws_stats["msgs"] += 1
            try:
                v = json.loads(m)
            except ValueError:
                continue
            for e in (v if isinstance(v, list) else [v]):
                if not isinstance(e, dict) or e.get("pool") not in PUMP_POOLS:
                    continue
                sig, slot = e.get("signature"), e.get("block")
                if not sig or not isinstance(slot, int):
                    ws_stats["no_sig"] += 1
                    continue
                now = time.time()
                with lock:
                    rows.append((now, slot, sig, e["pool"], e.get("action")))
                    slots_first.setdefault(slot, now)
                ws_stats["pump_rows"] += 1
        ws_stats["bytes"] = ws.bytes
        stop.set()

    blocks = {}          # slot -> {"sigs": {sig: index}, "time": blockTime, "at": t, ...}
    skipped = {}         # slot -> time confirmed skipped
    pending = queue.Queue()

    def fetcher():
        """Fetch each slot named by a row, finalized, as soon as served."""
        asked = set()
        tries = {}
        while not (stop.is_set() and pending.empty() and not tries):
            with lock:
                for s in list(slots_first):
                    if s not in asked:
                        asked.add(s)
                        tries[s] = (slots_first[s] + 0.3, 0)
            now = time.time()
            due = [s for s, (t, _) in tries.items() if t <= now]
            if not due:
                time.sleep(0.05)
                continue
            s = min(due)
            _, n = tries.pop(s)
            v = rpc.call("getBlock", [s, {"transactionDetails": "signatures", "rewards": False,
                                          "maxSupportedTransactionVersion": 1, "commitment": "finalized"}])
            r = (v or {}).get("result")
            code = ((v or {}).get("error") or {}).get("code")
            if r:
                blocks[s] = {"sigs": {g: i for i, g in enumerate(r["signatures"])}, "time": r["blockTime"],
                             "at": time.time(), "hash": r["blockhash"], "parent": r["parentSlot"]}
            elif code in (-32007, -32009) and n >= 2:
                skipped[s] = time.time()   # said skipped three times (several endpoints)
            elif n < 60:
                tries[s] = (time.time() + (0.3 if n < 10 else 2.0), n + 1)

    th = [threading.Thread(target=reader, daemon=True), threading.Thread(target=fetcher, daemon=True)]
    for t in th:
        t.start()
    th[0].join()
    th[1].join(timeout=180)

    # Join every row to its slot's block.
    res = {"rows": len(rows), "found": 0, "not_in_block": 0, "slot_skipped": 0, "slot_unfetched": 0,
           "delay_after_row": [], "delay_after_blocktime": []}
    missing = []
    found_sigs = []
    for (t, s, g, pool, action) in rows:
        b = blocks.get(s)
        if b is not None:
            if g in b["sigs"]:
                res["found"] += 1
                found_sigs.append(g)
                res["delay_after_row"].append(max(0.0, b["at"] - t))
                res["delay_after_blocktime"].append(b["at"] - b["time"])
            else:
                res["not_in_block"] += 1
                missing.append((s, g, pool, action))
        elif s in skipped:
            res["slot_skipped"] += 1
            missing.append((s, g, pool, action))
        else:
            res["slot_unfetched"] += 1

    # Status of the rows not found, and of a sample of found rows (failed?).
    def statuses(sigs):
        out = {}
        for i in range(0, len(sigs), 256):
            v = rpc.call("getSignatureStatuses", [sigs[i:i + 256], {"searchTransactionHistory": True}])
            for g, st in zip(sigs[i:i + 256], ((v or {}).get("result") or {}).get("value") or []):
                out[g] = st
        return out
    miss_st = statuses(list({m[1] for m in missing}))
    res["missing_detail"] = {}
    for (s, g, pool, action) in missing:
        st = miss_st.get(g)
        k = ("unknown_to_chain" if st is None else
             f"landed_slot_{'same' if st.get('slot') == s else 'other'}_{'failed' if st.get('err') else 'ok'}")
        res["missing_detail"][k] = res["missing_detail"].get(k, 0) + 1
    sample = random.sample(sorted(set(found_sigs)), min(1024, len(set(found_sigs))))
    st = statuses(sample)
    res["found_sample_status"] = {"checked": len(st), "failed": sum(1 for x in st.values() if x and x.get("err")),
                                  "no_status": sum(1 for x in st.values() if x is None)}

    def pct(a, p):
        a = sorted(a)
        return round(a[min(len(a) - 1, int(p * len(a)))], 2) if a else None
    for k in ("delay_after_row", "delay_after_blocktime"):
        a = res.pop(k)
        res[k] = {"p50": pct(a, .5), "p90": pct(a, .9), "p99": pct(a, .99), "max": pct(a, 1.0)}
    res["slots_with_rows"] = len(slots_first)
    res["blocks_fetched"] = len(blocks)
    res["slots_skipped"] = sorted(skipped)
    res["block_txs_avg"] = round(sum(len(b["sigs"]) for b in blocks.values()) / max(1, len(blocks)), 1)
    res["ws"] = ws_stats
    res["rpc"] = rpc.stats
    wire = sum(x["wire"] for x in rpc.stats.values())
    res["rpc_wire_per_block"] = round(wire / max(1, len(blocks)))
    res["seconds"] = secs
    json.dump(res, open(out_path, "w"), indent=1)
    print(json.dumps({k: v for k, v in res.items() if k != "rpc"}, indent=1))


if __name__ == "__main__":
    main()
