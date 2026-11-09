# Lock-free page census of the prod index.sqlite (read-only preads, no SQLite lock).
# Walks interior pages from each root, counts leaves, samples 300 leaves per tree
# for row counts, payload and overflow pages. argv[1]: JSON {name: rootpage}.
import os, random, struct, sys, json
P = '/var/lib/docker/volumes/6u5xevgcihosduqswjogl2jl_thp2-data/_data/thp2/index.sqlite'
U = 4096
f = os.open(P, os.O_RDONLY)
def page(n):
    return os.pread(f, U, (n - 1) * U)
def varint(b, i):
    v = 0
    for k in range(8):
        c = b[i + k]
        v = (v << 7) | (c & 0x7f)
        if c < 0x80:
            return v, i + k + 1
    return (v << 8) | b[i + 8], i + 9
def overflow_pages(p, index):
    X = (U - 12) * 64 // 255 - 23 if index else U - 35
    M = (U - 12) * 32 // 255 - 23
    if p <= X:
        return 0
    K = M + (p - M) % (U - 4)
    local = K if K <= X else M
    return -(-(p - local) // (U - 4))
def cells(b, off):
    t = b[off]
    n = struct.unpack('>H', b[off + 3:off + 5])[0]
    hdr = off + (12 if t in (2, 5) else 8)
    ptrs = [struct.unpack('>H', b[hdr + 2 * i:hdr + 2 * i + 2])[0] for i in range(n)]
    return t, n, ptrs
roots = json.loads(sys.argv[1])
random.seed(1)
for name, root in roots.items():
    interior = 0; leaves = []; ovf_int = 0; bad = 0
    stack = [root]
    while stack:
        pg = stack.pop()
        b = page(pg); off = 100 if pg == 1 else 0
        t = b[off]
        if t in (2, 5):
            _, n, ptrs = cells(b, off)
            interior += 1
            for p in ptrs:
                stack.append(struct.unpack('>I', b[p:p + 4])[0])
                if t == 2:
                    sz, _ = varint(b, p + 4); ovf_int += overflow_pages(sz, True)
            stack.append(struct.unpack('>I', b[off + 8:off + 12])[0])
        elif t in (10, 13):
            leaves.append(pg)
        else:
            bad += 1  # torn read while the writer commits: ignored
    sample = leaves if len(leaves) <= 300 else random.sample(leaves, 300)
    rows = ovf = payload = 0
    for pg in sample:
        b = page(pg); off = 100 if pg == 1 else 0
        t, n, ptrs = cells(b, off)
        if t not in (10, 13):
            continue
        rows += n
        for p in ptrs:
            if t == 13:
                sz, _ = varint(b, p)
            else:
                sz, _ = varint(b, p)
            payload += sz
            ovf += overflow_pages(sz, t == 10)
    k = len(leaves) / max(len(sample), 1)
    print(json.dumps(dict(name=name, interior=interior, leaves=len(leaves), bad=bad,
          est_rows=int(rows * k), est_overflow=int(ovf * k) + ovf_int,
          est_payload=int(payload * k))), flush=True)
