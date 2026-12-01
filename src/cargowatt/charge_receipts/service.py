from collections import Counter
from contextlib import closing, contextmanager
import json
from pathlib import Path
import sqlite3

from ..model import Conflict, ContractError, Missing, encoded
from .contracts import Exposure


DDL = '''
CREATE TABLE IF NOT EXISTS trace (
    kind TEXT NOT NULL CHECK (kind IN ('decision','outcome')),
    name TEXT NOT NULL, epoch INTEGER NOT NULL, token TEXT NOT NULL,
    occurred INTEGER NOT NULL, lane TEXT NOT NULL, body TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (kind, epoch, name)
);
CREATE UNIQUE INDEX IF NOT EXISTS unique_feedback ON trace(token) WHERE kind='outcome';
CREATE INDEX IF NOT EXISTS trace_window ON trace(kind,epoch,occurred);
'''

VERSION_INDEX = 'CREATE INDEX IF NOT EXISTS trace_version_window ON trace(kind,version,occurred)'

# Failure evidence belongs to the content version, not the activation epoch:
# a hold bumps the epoch but must not wash out the version's observations.
BACKFILL = (
    "UPDATE trace SET version=coalesce(json_extract(body,'$.version'),0) WHERE kind='decision'",
    '''UPDATE trace SET version=coalesce((SELECT decision.version FROM trace AS decision
        WHERE decision.kind='decision' AND decision.epoch=trace.epoch AND decision.name=trace.name),0)
       WHERE kind='outcome' ''',
)


class Trace:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.open() as store:
            store.execute('PRAGMA journal_mode=WAL')
            store.executescript(DDL)
            columns = {row['name'] for row in store.execute('PRAGMA table_info(trace)')}
            if 'version' not in columns:
                store.execute("ALTER TABLE trace ADD COLUMN version INTEGER NOT NULL DEFAULT 0")
                for statement in BACKFILL:
                    store.execute(statement)
            store.execute(VERSION_INDEX)

    @contextmanager
    def open(self, lock=False):
        with closing(sqlite3.connect(self.path,timeout=8,isolation_level=None)) as conn:
            conn.row_factory = sqlite3.Row
            with conn:
                if lock:
                    conn.execute('BEGIN IMMEDIATE')
                yield conn


def locate(conn, epoch, name):
    command = "SELECT * FROM trace WHERE kind='decision' AND epoch=? AND name=?"
    return conn.execute(command, (epoch,name)).fetchone()


def unpack(known, key):
    if known is None:
        return None
    if known['token'] != key.request_hash:
        raise Conflict('REUSED_REQUEST_ID')
    return json.loads(known['body'])


class Receipts:
    def __init__(self, file):
        self.store = Trace(file)

    def replay(self, key):
        with self.store.open() as conn:
            return unpack(locate(conn,key.epoch,key.request_id), key)

    def save(self, key, lane, decision, guard=None):
        with self.store.open(True) as conn:
            previous = unpack(locate(conn,key.epoch,key.request_id), key)
            if previous is not None:
                return previous
            if guard is not None:
                # Verify the activation generation inside the write transaction
                # so a concurrent drift cannot leave an orphan receipt behind.
                guard()
            message = decision | dict(run=key.request_id, epoch=key.epoch, version=key.version)
            statement = "INSERT INTO trace VALUES ('decision', ?, ?, ?, ?, ?, ?, ?)"
            conn.execute(statement,(key.request_id,key.epoch,key.request_hash,key.at,lane,encoded(message),key.version))
        return message

    def record_outcome(self, report):
        event = Exposure.parse(report)
        expected = encoded({'failed':event.failed})
        with self.store.open(lock=True) as conn:
            entry = locate(conn,event.epoch,event.run)
            if entry is None:
                raise Missing('EXPOSURE_NOT_FOUND')
            if event.at < entry['occurred']:
                raise ContractError('OUTCOME_PRECEDES_REQUEST')
            lane = entry['lane']
            version = entry['version']
            sql = """SELECT name,epoch,token,occurred,lane,body,version FROM trace
                     WHERE kind='outcome' AND (token=? OR (epoch=? AND name=?))"""
            matches = conn.execute(sql,(event.event,event.epoch,event.run)).fetchall()
            shape = (event.run,event.epoch,event.event,event.at,lane,expected,version)
            if matches and (len(matches)>1 or tuple(matches[0]) != shape):
                raise Conflict('OUTCOME_ALREADY_RECORDED')
            if not matches:
                conn.execute("INSERT INTO trace VALUES ('outcome', ?, ?, ?, ?, ?, ?, ?)",
                             (event.run,event.epoch,event.event,event.at,lane,expected,version))
        return {'event':event.event,'route':lane,'duplicate':bool(matches)}

    def observations(self, version, earliest, cutoff):
        stats = '''SELECT lane, count(*) AS seen, sum(json_extract(body,'$.failed')) AS bad
                   FROM trace WHERE kind='outcome' AND version=? AND occurred BETWEEN ? AND ? GROUP BY lane'''
        with self.store.open() as conn:
            return {lane:dict(total=seen,failed=bad) for lane,seen,bad in conn.execute(stats,(version,earliest,cutoff-1))}

    def summary(self, epoch):
        reasons, routes = Counter(), Counter()
        with self.store.open() as conn:
            sql = "SELECT lane, json_extract(body,'$.filtered') FROM trace WHERE kind='decision' AND epoch=?"
            for lane, denied in conn.execute(sql,(epoch,)):
                routes[lane] += 1
                reasons.update(json.loads(denied or '{}'))
        return dict(requests=routes.total(),routes=dict(routes),filtered=dict(reasons))

    def recall_decision(self, epoch, run):
        with self.store.open() as conn:
            entry = locate(conn,epoch,run)
            if entry is None:
                raise Missing('RUN_NOT_FOUND')
            return dict(run=run,epoch=epoch,at=entry['occurred'],route=entry['lane'],response=json.loads(entry['body']))

    def timeline(self, epoch, after, limit):
        search = "SELECT name,occurred,lane FROM trace WHERE kind='decision' AND epoch=? AND occurred>=? ORDER BY occurred,name LIMIT ?"
        with self.store.open() as conn:
            return [dict(run=name,at=when,route=lane) for name,when,lane in conn.execute(search,(epoch,after,limit))]
