"""Accept sorted input runs against an original ledger of occurrence ordinals."""
import json

from .wire import array, digest, encode, fields, identifier, integer, require, text

SCHEMA = '''
CREATE TABLE IF NOT EXISTS datasets (
  dataset TEXT PRIMARY KEY, rows_expected INTEGER NOT NULL,
  spill_ceiling INTEGER NOT NULL, seal TEXT
);
CREATE TABLE IF NOT EXISTS input_runs (
  dataset TEXT NOT NULL REFERENCES datasets(dataset), run TEXT NOT NULL,
  fingerprint TEXT NOT NULL, row_count INTEGER NOT NULL, PRIMARY KEY(dataset, run)
);
CREATE TABLE IF NOT EXISTS input_rows (
  dataset TEXT NOT NULL, run TEXT NOT NULL, offset INTEGER NOT NULL,
  sort_key INTEGER NOT NULL, ordinal INTEGER NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(dataset, run, offset), UNIQUE(dataset, ordinal),
  FOREIGN KEY(dataset, run) REFERENCES input_runs(dataset, run)
);
'''


def create(db, data):
    fields(data, 'dataset', 'rows_expected', 'spill_ceiling')
    name = identifier(data['dataset'], 'dataset')
    count = integer(data['rows_expected'], 'rows_expected', high=100_000)
    ceiling = integer(data['spill_ceiling'], 'spill_ceiling', high=100_000_000)
    existing = db.execute('SELECT * FROM datasets WHERE dataset=?', (name,)).fetchone()
    if existing:
        require((count, ceiling) == (existing['rows_expected'], existing['spill_ceiling']),
                'dataset_conflict', dataset=name)
        return {'status': 'dataset_present', 'dataset': name}
    db.execute('INSERT INTO datasets VALUES(?,?,?,NULL)', (name, count, ceiling))
    return {'status': 'dataset_created', 'dataset': name}


def dataset(db, name):
    name = identifier(name, 'dataset')
    row = db.execute('SELECT * FROM datasets WHERE dataset=?', (name,)).fetchone()
    require(row is not None, 'unknown_dataset', dataset=name)
    return row


def validate_rows(data, count):
    values = array(data, 'rows')
    previous = None
    ordinals = set()
    for row in values:
        fields(row, 'key', 'ordinal', 'payload')
        key = integer(row['key'], 'key', low=-(2**53-1))
        ordinal = integer(row['ordinal'], 'ordinal', high=count-1)
        text(row['payload'], 'payload')
        require(ordinal not in ordinals, 'ordinal_repeated_in_run', ordinal=ordinal)
        require(previous is None or (key, ordinal) > previous, 'run_out_of_order',
                ordinal=ordinal, key=key)
        previous = key, ordinal
        ordinals.add(ordinal)
    return values, ordinals


def add_run(db, data):
    fields(data, 'dataset', 'run', 'rows')
    source = dataset(db, data['dataset'])
    name = source['dataset']
    run = identifier(data['run'], 'run')
    values, ordinals = validate_rows(data['rows'], source['rows_expected'])
    fingerprint = digest(values)
    existing = db.execute('SELECT fingerprint FROM input_runs WHERE dataset=? AND run=?',
                          (name, run)).fetchone()
    if existing:
        require(existing['fingerprint'] == fingerprint, 'immutable_run_conflict', run=run)
        return {'status': 'run_present', 'run': run, 'fingerprint': fingerprint}
    require(source['seal'] is None, 'dataset_already_sealed', dataset=name)
    occupied = {row[0] for row in db.execute('SELECT ordinal FROM input_rows WHERE dataset=?', (name,))}
    collision = sorted(occupied & ordinals)
    require(not collision, 'ordinal_owned_by_other_run', ordinals=collision)
    db.execute('INSERT INTO input_runs VALUES(?,?,?,?)', (name, run, fingerprint, len(values)))
    db.executemany('INSERT INTO input_rows VALUES(?,?,?,?,?,?)', (
        (name, run, offset, row['key'], row['ordinal'], encode(row['payload']))
        for offset, row in enumerate(values)
    ))
    return {'status': 'run_ingested', 'run': run, 'rows': len(values), 'fingerprint': fingerprint}


def members(db, name):
    return [dict(row) for row in db.execute(
        'SELECT run,fingerprint,row_count FROM input_runs WHERE dataset=? ORDER BY run', (name,)
    )]


def seal(db, data):
    fields(data, 'dataset')
    source = dataset(db, data['dataset'])
    name = source['dataset']
    declared = source['rows_expected']
    seen = {row[0] for row in db.execute('SELECT ordinal FROM input_rows WHERE dataset=?', (name,))}
    absent = sorted(set(range(declared)) - seen)
    require(not absent, 'ordinal_coverage_incomplete', missing_count=len(absent), first_missing=absent[:20])
    listing = members(db, name)
    seal_id = digest([name, declared, listing])
    if source['seal']:
        require(source['seal'] == seal_id, 'seal_evidence_changed', dataset=name)
        return {'status': 'dataset_seal_present', 'seal': seal_id, 'runs': listing}
    db.execute('UPDATE datasets SET seal=? WHERE dataset=?', (seal_id, name))
    return {'status': 'dataset_sealed', 'seal': seal_id, 'runs': listing}


def next_row(db, name, run, offset):
    row = db.execute('SELECT sort_key,ordinal,payload FROM input_rows WHERE dataset=? AND run=? AND offset=?',
                     (name, run, offset)).fetchone()
    if row is None:
        return None
    return {'key': row['sort_key'], 'ordinal': row['ordinal'], 'payload': json.loads(row['payload'])}
