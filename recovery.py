"""A single-host lease queue with a monotonically increasing attempt number."""
import sqlite3
import time
from contextlib import closing, contextmanager
from typing import NamedTuple


class Lease(NamedTuple):
    task: str
    worker: str
    attempt: int


class Queue:
    def __init__(self, path, clock=time.time):
        self.path = path
        self.clock = clock
        with self.write() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    task TEXT PRIMARY KEY NOT NULL,
                    state TEXT NOT NULL DEFAULT 'queued',
                    worker TEXT,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    deadline REAL
                )
            """)

    @contextmanager
    def write(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            # Read the clock only after acquiring the writer lock.
            db.execute("BEGIN IMMEDIATE")
            yield db

    def submit(self, task):
        with self.write() as db:
            db.execute("INSERT INTO jobs(task) VALUES (?)", (task,))

    def claim(self, task, worker, seconds=30):
        if not isinstance(worker, str) or not worker.strip():
            raise ValueError("worker required")
        if type(seconds) is not int or not 1 <= seconds <= 86400:
            raise ValueError("lease must last 1 to 86400 seconds")
        with self.write() as db:
            now = self.clock()
            row = db.execute("""
                UPDATE jobs SET state='running', worker=?, attempt=attempt+1, deadline=?
                WHERE task=? AND (state='queued' OR (state='running' AND deadline<=?))
                RETURNING attempt
            """, (worker, now + seconds, task, now)).fetchone()
            return Lease(task, worker, row[0]) if row else None

    def finish(self, lease, outcome):
        if outcome not in ('done', 'failed', 'queued'):
            raise ValueError("unknown outcome")
        with self.write() as db:
            change = db.execute("""
                UPDATE jobs SET state=?, worker=NULL, deadline=NULL
                WHERE task=? AND worker=? AND attempt=?
                  AND state='running' AND deadline>?
            """, (outcome, *lease, self.clock()))
            return change.rowcount == 1

    def state(self, task):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT state, attempt FROM jobs WHERE task=?", (task,)).fetchone()


if __name__ == '__main__':
    from tempfile import TemporaryDirectory
    with TemporaryDirectory() as folder:
        now = 0
        queue = Queue(folder + '/demo.db', lambda: now)
        queue.submit('report')
        first = queue.claim('report', 'worker-A')
        now = 30
        replacement = queue.claim('report', 'worker-B')
        print('Late failure accepted?', queue.finish(first, 'failed'))
        print('Replacement accepted?', queue.finish(replacement, 'done'))
        print('Final state and attempt:', queue.state('report'))
