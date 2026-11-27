"""One process owns the SQLite database; no lock is held across an await."""
import fcntl
import json
import os
from pathlib import Path
import sqlite3


class Store:
    def __init__(self, path: str):
        target = Path(path)
        self.path = target.resolve()
        self.service = None
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = open(str(target) + '.lock', 'a')
        os.chmod(str(target) + '.lock', 0o600)
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.lock.close()
            raise RuntimeError('database_already_in_use') from None
        self.db = sqlite3.connect(target)
        os.chmod(target, 0o600)
        self.db.execute('PRAGMA journal_mode=DELETE')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS records (
                kind TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
                PRIMARY KEY(kind, key));
        ''')
        # Interrupted non-replayable delivery is unknown. DBOS owns workflow recovery.
        for key, value in self.all('deliveries'):
            if value.get('status') == 'running':
                self.put('deliveries', key, {**value, 'status': 'unknown'})

    def get(self, kind, key):
        row = self.db.execute('SELECT value FROM records WHERE kind=? AND key=?',
                              (kind, key)).fetchone()
        return json.loads(row[0]) if row else None

    def all(self, kind):
        return [(key, json.loads(value)) for key, value in self.db.execute(
            'SELECT key,value FROM records WHERE kind=?', (kind,)).fetchall()]

    def put(self, kind, key, value):
        self.batch((kind, key, value))

    def batch(self, *records):
        with self.db:
            self.db.executemany('INSERT OR REPLACE INTO records VALUES(?,?,?)',
                [(kind, key, json.dumps(value, ensure_ascii=False, allow_nan=False))
                 for kind, key, value in records])

    def close(self):
        if self.service is not None and self.service.started:
            raise RuntimeError('use_await_store_aclose_for_running_service')
        self.db.close()
        self.lock.close()

    async def aclose(self):
        if self.service is not None:
            await self.service.close()
        self.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.aclose()
