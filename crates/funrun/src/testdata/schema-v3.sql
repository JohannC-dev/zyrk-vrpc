-- funrun store schema v3 exactly as PR #34 creates it (crates/funrun/src/store.rs,
-- Store::open), used by the migration test (store.rs, tests). Do not edit.
CREATE TABLE IF NOT EXISTS programs(account TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL,
              state_version INTEGER NOT NULL, paused INTEGER NOT NULL, state_rev INTEGER NOT NULL DEFAULT 0,
              PRIMARY KEY(account,name));
            CREATE TABLE IF NOT EXISTS versions(account TEXT NOT NULL, program TEXT NOT NULL, version TEXT NOT NULL,
              code TEXT NOT NULL, manifest TEXT NOT NULL, PRIMARY KEY(account,program,version));
            CREATE TABLE IF NOT EXISTS state(account TEXT NOT NULL, program TEXT NOT NULL, key TEXT NOT NULL,
              value TEXT NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(account,program,key));
            CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, account TEXT NOT NULL, program TEXT NOT NULL,
              version TEXT NOT NULL, workflow TEXT NOT NULL, status TEXT NOT NULL, created INTEGER NOT NULL,
              available_at INTEGER, expires_at INTEGER, subscription TEXT, parent TEXT, body TEXT NOT NULL,
              wseq INTEGER, spawn TEXT);
            CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, available_at);
            CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(account, program, created);
            CREATE INDEX IF NOT EXISTS jobs_workflow ON jobs(workflow);
            CREATE INDEX IF NOT EXISTS jobs_parent ON jobs(parent);
            CREATE INDEX IF NOT EXISTS jobs_subscription ON jobs(account, program, subscription, status);
            CREATE TABLE IF NOT EXISTS workflows(id TEXT PRIMARY KEY, account TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0, reads INTEGER NOT NULL DEFAULT 0,
              outputs INTEGER NOT NULL DEFAULT 0, read_ms REAL NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS subscriptions(account TEXT NOT NULL, program TEXT NOT NULL, name TEXT NOT NULL,
              body TEXT NOT NULL, PRIMARY KEY(account,program,name));
            CREATE TABLE IF NOT EXISTS idempotency(account TEXT NOT NULL, program TEXT NOT NULL, token TEXT NOT NULL,
              job TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(account,program,token));
            CREATE TABLE IF NOT EXISTS measurements(account TEXT NOT NULL, day TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0, wall REAL NOT NULL DEFAULT 0,
              reads INTEGER NOT NULL DEFAULT 0, outputs INTEGER NOT NULL DEFAULT 0,
              read_ms REAL NOT NULL DEFAULT 0, PRIMARY KEY(account,day));
            CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL,
              execution TEXT NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_account ON events(account, seq);
            CREATE INDEX IF NOT EXISTS events_execution ON events(execution);
            CREATE INDEX IF NOT EXISTS events_created ON events(created);
            CREATE TABLE IF NOT EXISTS event_heads(account TEXT PRIMARY KEY, head INTEGER NOT NULL,
              pruned INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS price_leases(id TEXT PRIMARY KEY, body TEXT NOT NULL);
PRAGMA user_version=3;
