import sqlite3, time, sys, os
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute('PRAGMA cache_size=-262144')
mints = [r[0] for r in c.execute("SELECT DISTINCT mint FROM token_days WHERE day=20762 LIMIT 7000")]
def run(day, rows, chunk):
    worst = 0
    for i in range(0, len(rows), chunk):
        c.execute('BEGIN')
        for m in rows[i:i+chunk]:
            c.execute("INSERT INTO token_days VALUES(?,?,?,?,?)", (m, day, 5, os.urandom(40), os.urandom(240)))
        t = time.time(); c.execute('COMMIT'); worst = max(worst, time.time() - t)
    return round(worst * 1000)
for trial in range(4):
    a = run(30000 + 2 * trial, mints, 7000)
    b = run(30001 + 2 * trial, mints, 500)
    print('one commit of 7000:', a, 'ms   worst commit of 500:', b, 'ms')
c.execute("DELETE FROM token_days WHERE day>=30000")
