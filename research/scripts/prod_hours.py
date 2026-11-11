import sqlite3,json
D='/var/lib/docker/volumes/6u5xevgcihosduqswjogl2jl_thp2-data/_data/thp2/index.sqlite'
c=sqlite3.connect(f'file:{D}?mode=ro',uri=True,timeout=5)
print(c.execute('pragma page_size').fetchone(),c.execute('pragma page_count').fetchone(),c.execute('pragma freelist_count').fetchone(),c.execute('pragma journal_mode').fetchone())
for r in c.execute("select type,name,tbl_name,rootpage,sql from sqlite_schema"): print(r)
rows=c.execute('select hour,name,rows,blocks,data_bytes,sig_bytes from hours order by hour').fetchall()
wt=dict(c.execute('select hour,revision from wallet_trades_hours').fetchall())
print(len(rows),len(wt))
for r in rows: print(json.dumps(list(r)+[r[0] in wt]))
