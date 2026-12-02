import json
import sqlite3
from datetime import date, datetime, timezone
from contextlib import closing
from .storage import file_checksum


class Manifest:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS batches (
          batch_id TEXT PRIMARY KEY, signature TEXT NOT NULL, source TEXT NOT NULL,
          province_id INTEGER NOT NULL, province_name TEXT NOT NULL,
          start_date TEXT NOT NULL, end_date TEXT NOT NULL, params TEXT NOT NULL,
          endpoint TEXT NOT NULL, path TEXT NOT NULL UNIQUE, status TEXT NOT NULL,
          checksum TEXT, size_bytes INTEGER, metadata TEXT, retrieved_at TEXT, error TEXT
        );
        CREATE INDEX IF NOT EXISTS coverage_idx ON batches(signature,status,start_date,end_date);
        CREATE TABLE IF NOT EXISTS attempts (
          id INTEGER PRIMARY KEY, batch_id TEXT NOT NULL, started REAL NOT NULL,
          weight INTEGER NOT NULL, status INTEGER, outcome TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS attempts_time ON attempts(started);
        CREATE TABLE IF NOT EXISTS controls (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        ''')

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def reserve(self, batch, path):
        with self.db:
            self.db.execute('''INSERT INTO batches(batch_id,signature,source,province_id,province_name,start_date,end_date,params,endpoint,path,status)
            VALUES(?,?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT(batch_id) DO NOTHING''',
            (batch.batch_id,batch.signature,batch.source,batch.province_id,batch.province_name,str(batch.start),str(batch.end),json.dumps(batch.params,sort_keys=True),batch.endpoint,str(path)))
        return self.get(batch.batch_id)

    def get(self, batch_id):
        return self.db.execute('SELECT * FROM batches WHERE batch_id=?',(batch_id,)).fetchone()

    def state(self, batch_id, status, error=None):
        with self.db:
            self.db.execute('UPDATE batches SET status=?,error=? WHERE batch_id=?',(status,error,batch_id))

    def prepared(self, batch_id, digest, size, metadata):
        with self.db:
            self.db.execute("UPDATE batches SET status='prepared',checksum=?,size_bytes=?,metadata=?,retrieved_at=? WHERE batch_id=?",(digest,size,json.dumps(metadata),datetime.now(timezone.utc).isoformat(),batch_id))

    def reconcile(self, root):
        for row in self.db.execute('SELECT * FROM batches').fetchall():
            path = root / row['path']
            if path.exists():
                if not row['checksum'] or path.stat().st_size != row['size_bytes'] or file_checksum(path) != row['checksum']:
                    raise RuntimeError(f'Unverified or corrupt file: {path}; manual investigation required')
                self.state(row['batch_id'],'validated')
            elif row['status'] == 'validated':
                self.state(row['batch_id'],'pending','Previously validated file missing')
            elif row['status'] in ('in_progress','prepared'):
                self.state(row['batch_id'],'interrupted')

    def coverage(self, signature):
        return [(date.fromisoformat(r[0]),date.fromisoformat(r[1])) for r in self.db.execute("SELECT start_date,end_date FROM batches WHERE signature=? AND status='validated'",(signature,))]

    def control(self, key):
        row = self.db.execute('SELECT value FROM controls WHERE key=?',(key,)).fetchone()
        return row[0] if row else None

    def set_control(self, key, value):
        with self.db:
            self.db.execute('INSERT INTO controls VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',(key,str(value)))
