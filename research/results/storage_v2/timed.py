import subprocess, sys, time, resource
t = time.time()
r = subprocess.run(sys.argv[1:])
u = resource.getrusage(resource.RUSAGE_CHILDREN)
print(f'{{"wall_s": {time.time()-t:.1f}, "user_s": {u.ru_utime:.1f}, "sys_s": {u.ru_stime:.1f}, "max_rss_mb": {u.ru_maxrss/1024:.0f}, "exit": {r.returncode}}}', file=sys.stderr)
sys.exit(r.returncode)
