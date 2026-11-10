# Polls an index read-only like an API request until the stop file exists;
# prints the slowest reads (ms).
import sqlite3, sys, time, os
path, stop = sys.argv[1], sys.argv[2]
lat = []
while not os.path.exists(stop):
    t = time.time()
    try:
        c = sqlite3.connect(f'file:{path}?mode=ro', uri=True, timeout=120)
        c.execute('BEGIN'); c.execute('SELECT count(*) FROM hours').fetchone(); c.execute('COMMIT'); c.close()
    except Exception as e:
        print('error', e)
    lat.append((time.time() - t) * 1000)
    time.sleep(0.005)
lat.sort()
print({'reads': len(lat), 'p50_ms': round(lat[len(lat)//2], 2), 'p99_ms': round(lat[int(len(lat)*0.99)], 2), 'max_ms': round(lat[-1], 1)})
