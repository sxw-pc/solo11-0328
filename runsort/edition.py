"""Issue independent edition permits and commit output with its contract receipt."""
import hashlib
import json

from .intake import dataset
from .merge import charge, selection
from .plans import clear_spill, work
from .wire import digest, encode, fields, identifier, integer, require

SCHEMA = '''
CREATE TABLE IF NOT EXISTS edition_permits (
  permit TEXT PRIMARY KEY, dataset TEXT NOT NULL REFERENCES datasets(dataset),
  issuer TEXT NOT NULL, worker TEXT NOT NULL, edition TEXT NOT NULL,
  stride INTEGER NOT NULL, phase INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS edition_manifests (
  manifest TEXT PRIMARY KEY, job TEXT NOT NULL UNIQUE REFERENCES merge_work(job),
  dataset TEXT NOT NULL REFERENCES datasets(dataset), edition TEXT NOT NULL,
  input_seal TEXT NOT NULL, contract TEXT NOT NULL, input_rows INTEGER NOT NULL,
  output_rows INTEGER NOT NULL, row_fingerprint TEXT NOT NULL, predecessor TEXT
);
CREATE TABLE IF NOT EXISTS edition_rows (
  manifest TEXT NOT NULL REFERENCES edition_manifests(manifest), position INTEGER NOT NULL,
  sort_key INTEGER NOT NULL, ordinal INTEGER NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(manifest,position), UNIQUE(manifest,ordinal)
);
CREATE TABLE IF NOT EXISTS edition_heads (
  dataset TEXT NOT NULL REFERENCES datasets(dataset), edition TEXT NOT NULL,
  manifest TEXT NOT NULL REFERENCES edition_manifests(manifest), PRIMARY KEY(dataset,edition)
);
'''


def permit_full(db, data):
    fields(data, 'permit', 'dataset', 'issuer', 'worker')
    require(data['issuer'] == 'records-office', 'full_issuer_required')
    return grant(db, data, 'full', 1, 0)


def permit_sample(db, data):
    fields(data, 'permit', 'dataset', 'issuer', 'worker', 'stride', 'phase')
    require(data['issuer'] == 'digest-editor', 'sample_issuer_required')
    stride = integer(data['stride'], 'stride', 2, 100)
    phase = integer(data['phase'], 'phase', 0, stride-1)
    return grant(db, data, 'sample', stride, phase)


def grant(db, data, edition, stride, phase):
    name = identifier(data['permit'], 'permit')
    source = dataset(db, data['dataset'])
    worker = identifier(data['worker'], 'worker')
    signature = source['dataset'], data['issuer'], worker, edition, stride, phase
    previous = db.execute('SELECT * FROM edition_permits WHERE permit=?', (name,)).fetchone()
    if previous:
        require(tuple(previous)[1:] == signature, 'immutable_permit_conflict', permit=name)
        return {'status': 'permit_present', 'permit': name, 'edition': edition}
    db.execute('INSERT INTO edition_permits VALUES(?,?,?,?,?,?,?)', (name, *signature))
    return {'status': 'edition_authorized', 'permit': name, 'edition': edition, 'worker': worker}


def expected_selected(count, permit):
    if permit['edition'] == 'full':
        return count
    residue = permit['phase']
    return 0 if residue >= count else 1 + (count - 1 - residue) // permit['stride']


def validate_spill(db, job, plan, permit):
    """Stream the spill and its immutable origin, hashing in stable output order."""
    name = job['job']
    checksum = hashlib.sha256()
    prior = None
    visited = position = used = 0
    chunks = db.execute('SELECT * FROM spill_chunks WHERE job=? ORDER BY chunk', (name,))
    for sequence, chunk in enumerate(chunks, 1):
        require(chunk['chunk'] == sequence and chunk['first_position'] == position,
                'spill_chunk_discontinuity', chunk=sequence)
        restored = []
        selected = db.execute('''
            SELECT s.*,i.sort_key AS origin_key,i.payload AS origin_payload
            FROM spill_rows s LEFT JOIN input_rows i ON i.dataset=? AND i.ordinal=s.ordinal
            WHERE s.job=? AND s.chunk=? ORDER BY s.position
        ''', (plan['dataset'], name, sequence))
        for entry in selected:
            key = entry['sort_key'], entry['ordinal']
            require(entry['position'] == position and (prior is None or prior < key),
                    'spill_not_stable', position=position)
            require((entry['sort_key'], entry['payload']) == (entry['origin_key'], entry['origin_payload']),
                    'spill_origin_mismatch', ordinal=entry['ordinal'])
            row = {'key': key[0], 'ordinal': key[1], 'payload': json.loads(entry['payload'])}
            require(selection(permit, row), 'spill_outside_edition', ordinal=entry['ordinal'])
            restored.append(row)
            checksum.update((encode(row)+'\n').encode('ascii'))
            prior = key
            position += 1
        size = sum(map(charge, restored))
        require((len(restored), size, digest(restored)) ==
                (chunk['rows'], chunk['charged_bytes'], chunk['fingerprint']),
                'spill_chunk_evidence_changed', chunk=sequence)
        visited += chunk['visited']
        used += size
    require(visited == job['visited'] == plan['row_count'], 'manifest_scan_incomplete')
    require(position == job['kept'] == expected_selected(visited, permit), 'manifest_coverage_mismatch')
    require(used == job['used'] <= job['reserved'], 'manifest_spill_charge_mismatch')
    return checksum.hexdigest()


def receipt(db, job):
    result = dict(db.execute('SELECT * FROM edition_manifests WHERE job=?', (job,)).fetchone())
    result['contract'] = json.loads(result['contract'])
    return result


def publish(db, data):
    fields(data, 'job', 'worker')
    job = work(db, data['job'], data['worker'])
    name = job['job']
    if job['state'] == 'published':
        return {'status': 'edition_recovered', 'manifest': receipt(db, name)}
    require(job['state'] == 'ready', 'merge_not_ready', state=job['state'])
    plan = db.execute('SELECT * FROM merge_plans WHERE plan=?', (job['plan'],)).fetchone()
    permit = db.execute('SELECT * FROM edition_permits WHERE permit=?', (job['permit'],)).fetchone()
    edition = permit['edition']
    head = db.execute('SELECT manifest FROM edition_heads WHERE dataset=? AND edition=?',
                      (plan['dataset'], edition)).fetchone()
    predecessor = head[0] if head else None
    require(predecessor == job['base_edition'], 'edition_head_moved', current=predecessor)
    mark = validate_spill(db, job, plan, permit)
    contract = {'issuer': permit['issuer'], 'permit': permit['permit'], 'scope': edition,
                'stride': permit['stride'], 'phase': permit['phase']}
    manifest = digest([name, plan['fingerprint'], contract, predecessor, mark])
    db.execute('INSERT INTO edition_manifests VALUES(?,?,?,?,?,?,?,?,?,?)',
               (manifest, name, plan['dataset'], edition, plan['input_seal'], encode(contract),
                job['visited'], job['kept'], mark, predecessor))
    db.execute('''INSERT INTO edition_rows SELECT ?,position,sort_key,ordinal,payload
                  FROM spill_rows WHERE job=?''', (manifest, name))
    db.execute('''INSERT INTO edition_heads VALUES(?,?,?) ON CONFLICT(dataset,edition)
                  DO UPDATE SET manifest=excluded.manifest''', (plan['dataset'], edition, manifest))
    clear_spill(db, name)
    db.execute("UPDATE merge_work SET state='published' WHERE job=?", (name,))
    return {'status': 'edition_published', 'manifest': receipt(db, name)}


def fetch_rows(db, name, after, limit):
    identifier(name, 'manifest')
    require(db.execute('SELECT 1 FROM edition_manifests WHERE manifest=?', (name,)).fetchone(),
            'unknown_manifest', manifest=name)
    return [{'position': row['position'], 'key': row['sort_key'], 'ordinal': row['ordinal'],
             'payload': json.loads(row['payload'])} for row in db.execute(
                 'SELECT * FROM edition_rows WHERE manifest=? AND position>? ORDER BY position LIMIT ?',
                 (name, after, limit)
             )]
