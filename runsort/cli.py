"""Operator commands with deterministic JSON output and read-only evidence access."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .demo import demo
from .edition import fetch_rows
from .journal import apply, archive, audit, business_tables, connection, snapshot
from .service import HANDLERS, SCHEMA
from .wire import Refusal, integer, require


def read_json(filename):
    if filename == '-':
        return json.load(sys.stdin)
    return json.loads(Path(filename).read_text(encoding='utf-8-sig'))


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument('--db', required=True, help='SQLite file; use a fresh file for demo or replay')
    commands = root.add_subparsers(dest='operation', required=True)
    write = commands.add_parser('command', help='Submit one journaled business decision')
    write.add_argument('action', choices=sorted(HANDLERS))
    write.add_argument('id', help='Client command identity for exact retries')
    write.add_argument('file', help='JSON object in a file, or - for stdin')
    commands.add_parser('demo', help='Exercise the museum manifest fixture')
    commands.add_parser('audit', help='Re-execute original commands and compare every projection')
    commands.add_parser('export', help='Export original command envelopes in sequence')
    columns = commands.add_parser('snapshot', help='Read rows from a business table')
    columns.add_argument('table', nargs='?')
    verify = commands.add_parser('replay', help='Rebuild original commands into a fresh SQLite file')
    verify.add_argument('file')
    rows = commands.add_parser('rows', help='Read ordered occurrences from one published manifest')
    rows.add_argument('manifest')
    rows.add_argument('--after', type=int, default=-1)
    rows.add_argument('--limit', type=int, default=100)
    return root


def process(db, args):
    operation = args.operation
    if operation == 'command':
        return apply(db, HANDLERS, {'id': args.id, 'action': args.action, 'input': read_json(args.file)})
    if operation == 'demo':
        return demo(db)
    if operation == 'audit':
        return audit(db, SCHEMA, HANDLERS)
    if operation == 'export':
        return archive(db)
    if operation == 'snapshot':
        return snapshot(db, args.table) if args.table else business_tables(db)
    if operation == 'rows':
        return fetch_rows(db, args.manifest, integer(args.after, 'after', -1),
                          integer(args.limit, 'limit', 1, 1000))
    require(not db.execute('SELECT count FROM journal_tail').fetchone()[0], 'replay_requires_empty_database')
    raw = read_json(args.file)
    require(type(raw) is list, 'replay_expected_command_array')
    return [apply(db, HANDLERS, command) for command in raw]


def main(argv=None):
    args = parser().parse_args(argv)
    readonly = args.operation in {'audit', 'export', 'snapshot', 'rows'}
    try:
        with connection(args.db, SCHEMA, readonly=readonly) as db:
            payload = process(db, args)
    except (OSError, sqlite3.Error, ValueError, Refusal) as error:
        if isinstance(error, Refusal):
            payload = error.result
        else:
            payload = {'status': 'operation_failed', 'error': str(error)}
        if args.operation == 'audit':
            payload['verified'] = False
        print(json.dumps(payload, sort_keys=True))
        return 2
    print(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=True))
    return 1 if args.operation == 'audit' and not payload['verified'] else 0
