import sqlite3, sys, time
d = sys.argv[1]
t = time.time()
c = sqlite3.connect(d + '/index.sqlite')
c.execute('PRAGMA cache_size=-1000000')
c.execute('CREATE TEMP TABLE k(addr BLOB, id INTEGER)')
data = open(d + '/addrs.bin', 'rb').read()
Z = bytes(32)
def gen():
    for i in range(len(data) // 32):
        a = data[i*32:(i+1)*32]
        if a != Z:
            yield (a, i)
c.executemany('INSERT INTO k VALUES(?,?)', gen())
c.execute('INSERT OR IGNORE INTO keys SELECT addr, max(id) FROM k GROUP BY addr')
c.commit()
print(c.execute('select count(*) from keys').fetchone(), time.time() - t)
