"""Journal a domain command and its projections in the same write transaction."""
from contextlib import closing, contextmanager
import json
from pathlib import Path
import sqlite3

from .wire import Refusal, digest, encode, identifier

JOURNAL = '''
CREATE TABLE IF NOT EXISTS command_journal (
    seq INTEGER PRIMARY KEY,
    command_id TEXT NOT NULL UNIQUE,
    raw TEXT NOT NULL,
    outcome TEXT NOT NULL,
    link TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS journal_tail (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    count INTEGER NOT NULL,
    link TEXT NOT NULL
);
INSERT OR IGNORE INTO journal_tail VALUES(1,0,'genesis');
'''


@contextmanager
def connection(path, schema, *, readonly=False):
    source = Path(path).resolve().as_uri() + '?mode=ro' if readonly else path
    with closing(sqlite3.connect(source, uri=readonly)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys = ON')
        if not readonly:
            initialize(db, schema)
        yield db


def initialize(db, schema):
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA foreign_keys = ON')
    db.executescript(JOURNAL + schema)
    db.commit()


def envelope(raw):
    if type(raw) is not dict or set(raw) != {'id', 'action', 'input'}:
        raise Refusal('invalid_envelope')
    identifier(raw['id'], 'id')
    identifier(raw['action'], 'action')
    return encode(raw)


def recorded(db, raw):
    """Return this ledger's original outcome for an envelope without re-executing it.

    A receipt only ever belongs to the database whose journal holds it.  It is
    evidence of a local decision, never a predecessor or an edition head.
    """
    original = envelope(raw)
    found = db.execute('SELECT raw,outcome FROM command_journal WHERE command_id=?',
                       (raw['id'],)).fetchone()
    if found is None:
        return None
    if found['raw'] != original:
        return {'status': 'command_id_conflict', 'id': raw['id']}
    return json.loads(found['outcome'])


def apply(db, handlers, raw):
    original = envelope(raw)
    with db:
        db.execute('BEGIN IMMEDIATE')
        found = recorded(db, raw)
        if found is not None:
            return found
        db.execute('SAVEPOINT decide')
        try:
            handler = handlers.get(raw['action'])
            if handler is None:
                raise Refusal('unknown_action', action=raw['action'])
            result = handler(db, raw['input'])
        except Refusal as exc:
            db.execute('ROLLBACK TO decide')
            result = exc.result
        db.execute('RELEASE decide')
        count, previous = db.execute('SELECT count,link FROM journal_tail').fetchone()
        seq = count + 1
        link = digest([seq, previous, raw, result])
        db.execute('INSERT INTO command_journal VALUES(?,?,?,?,?)',
                   (seq, raw['id'], original, encode(result), link))
        db.execute('UPDATE journal_tail SET count=?,link=?', (seq, link))
        return result


def business_tables(db):
    return [row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ) if row[0] not in {'command_journal', 'journal_tail'}]


def snapshot(db, table):
    if table not in business_tables(db):
        raise Refusal('unknown_projection', table=table)
    return [dict(row) for row in db.execute(f'SELECT * FROM "{table}"')]


def archive(db):
    return [json.loads(row[0]) for row in db.execute('SELECT raw FROM command_journal ORDER BY seq')]


def audit(db, schema, handlers):
    differences = []
    previous = 'genesis'
    seen = 0
    with closing(sqlite3.connect(':memory:')) as rebuilt:
        initialize(rebuilt, schema)
        db.execute('BEGIN')
        try:
            for row in db.execute('SELECT * FROM command_journal ORDER BY seq'):
                seen += 1
                seq = row['seq']
                if seen != seq:
                    differences.append({'kind': 'raw_gap', 'expected': seen, 'seq': seq})
                try:
                    raw = json.loads(row['raw'])
                    expected = json.loads(row['outcome'])
                    computed = apply(rebuilt, handlers, raw)
                    if computed != expected:
                        differences.append({'kind': 'archived_result', 'seq': seq})
                    if raw['id'] != row['command_id'] or digest([seq, previous, raw, expected]) != row['link']:
                        differences.append({'kind': 'journal_link', 'seq': seq})
                except (ValueError, TypeError, KeyError, Refusal) as exc:
                    differences.append({'kind': 'invalid_evidence', 'seq': seq,
                                        'error': type(exc).__name__})
                previous = row['link']
            tail = db.execute('SELECT count,link FROM journal_tail').fetchone()
            if tail is None or tuple(tail) != (seen, previous):
                differences.append({'kind': 'journal_tail'})
            actual_tables = set(business_tables(db))
            expected_tables = set(business_tables(rebuilt))
            for table in sorted(expected_tables | actual_tables):
                if table not in expected_tables or table not in actual_tables:
                    differences.append({'kind': 'missing_or_extra_table', 'table': table})
                    continue
                actual = sorted(encode(row) for row in snapshot(db, table))
                expected = sorted(encode(row) for row in snapshot(rebuilt, table))
                if actual != expected:
                    differences.append({'kind': 'projection', 'table': table,
                                        'observed_rows': len(actual), 'replayed_rows': len(expected)})
        finally:
            db.rollback()
    return {'verified': not differences, 'commands': seen, 'differences': differences}
