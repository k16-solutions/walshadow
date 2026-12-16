PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
CREATE TABLE IF NOT EXISTS settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  environment TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  body TEXT NOT NULL CHECK (json_valid(body) AND json_extract(body, '$.id') = id),
  busy INTEGER NOT NULL DEFAULT 0 CHECK (busy IN (0,1)),
  cluster TEXT AS (json_extract(body, '$.cluster')) NOT NULL,
  dbname TEXT AS (json_extract(body, '$.dbname')) NOT NULL,
  state TEXT AS (json_extract(body, '$.state')) NOT NULL,
  due INTEGER AS (json_extract(body, '$.due'))
) STRICT;
CREATE INDEX IF NOT EXISTS waiting ON jobs(busy,due);
CREATE UNIQUE INDEX IF NOT EXISTS live_database ON jobs(dbname) WHERE state!='offboarded';
CREATE TABLE IF NOT EXISTS requests (
  actor TEXT NOT NULL,
  key TEXT NOT NULL,
  digest TEXT NOT NULL,
  PRIMARY KEY (actor,key)
) STRICT;
CREATE TABLE IF NOT EXISTS audit (
  seq INTEGER PRIMARY KEY,
  at INTEGER NOT NULL,
  actor TEXT NOT NULL,
  tenant TEXT,
  action TEXT NOT NULL,
  result TEXT NOT NULL,
  details TEXT NOT NULL
) STRICT;
CREATE TRIGGER IF NOT EXISTS audit_update BEFORE UPDATE ON audit
BEGIN SELECT raise(ABORT,'audit is append only'); END;
DROP TRIGGER IF EXISTS audit_delete;
CREATE TRIGGER audit_delete BEFORE DELETE ON audit
WHEN OLD.seq > (SELECT max(seq) FROM audit) - 100000
BEGIN SELECT raise(ABORT,'audit is append only'); END;
CREATE TRIGGER IF NOT EXISTS audit_retain AFTER INSERT ON audit
WHEN NEW.seq > 100000
BEGIN DELETE FROM audit WHERE seq <= NEW.seq - 100000; END;
