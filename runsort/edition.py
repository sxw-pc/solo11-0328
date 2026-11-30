"""Issue independent edition permits and commit output with its contract receipt."""
import hashlib
import json

from .intake import dataset
from .merge import charge, selection
from .plans import advance_head, head, record_published, release, work
from .wire import array, digest, encode, fields, identifier, integer, require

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
CREATE TABLE IF NOT EXISTS edition_exports (
  handoff TEXT NOT NULL, manifest TEXT NOT NULL REFERENCES edition_manifests(manifest),
  peer TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(handoff, peer)
);
CREATE TABLE IF NOT EXISTS edition_adoptions (
  manifest TEXT PRIMARY KEY REFERENCES edition_manifests(manifest),
  source_job TEXT NOT NULL, source_handoff TEXT NOT NULL, document TEXT NOT NULL
);
'''

HANDOFF_FORMAT = 'runsort-handoff-1'
HANDOFF_FIELDS = ('format', 'dataset', 'edition', 'seal', 'plan', 'contract',
                  'predecessor', 'manifest', 'source_job', 'input_rows',
                  'output_rows', 'row_fingerprint', 'rows')
CONTRACT_FIELDS = ('issuer', 'permit', 'scope', 'stride', 'phase')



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
    predecessor = head(db, plan['dataset'], edition)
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
    advance_head(db, plan['dataset'], edition, predecessor, manifest)
    release(db, name)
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


def manifest_row(db, name):
    name = identifier(name, 'manifest')
    row = db.execute('SELECT * FROM edition_manifests WHERE manifest=?', (name,)).fetchone()
    require(row is not None, 'unknown_manifest', manifest=name)
    return row


def manifest_rows(db, name):
    return [{'position': row['position'], 'key': row['sort_key'], 'ordinal': row['ordinal'],
             'payload': json.loads(row['payload'])} for row in db.execute(
                 'SELECT * FROM edition_rows WHERE manifest=? ORDER BY position', (name,))]


def handoff_body(db, name):
    """Describe one committed manifest as portable evidence, independent of this database."""
    stored = db.execute('SELECT document FROM edition_adoptions WHERE manifest=?', (name,)).fetchone()
    if stored:
        return json.loads(stored['document'])
    manifest = manifest_row(db, name)
    origin = db.execute('''SELECT p.fingerprint,p.row_count FROM merge_work w
                           JOIN merge_plans p ON p.plan=w.plan WHERE w.job=?''',
                        (manifest['job'],)).fetchone()
    require(origin is not None, 'manifest_plan_missing', manifest=name)
    return {
        'format': HANDOFF_FORMAT,
        'dataset': manifest['dataset'],
        'edition': manifest['edition'],
        'seal': manifest['input_seal'],
        'plan': {'fingerprint': origin['fingerprint'], 'row_count': origin['row_count']},
        'contract': json.loads(manifest['contract']),
        'predecessor': manifest['predecessor'],
        'manifest': manifest['manifest'],
        'source_job': manifest['job'],
        'input_rows': manifest['input_rows'],
        'output_rows': manifest['output_rows'],
        'row_fingerprint': manifest['row_fingerprint'],
        'rows': manifest_rows(db, name),
    }


def handoff_document(db, name):
    """Return the exact, self-consistent JSON document for a committed manifest."""
    body = handoff_body(db, name)
    if 'claim' in body:
        return body
    return {**body, 'claim': digest(body)}


def handoff(db, data):
    """Write one committed manifest out for another desk; the JSON is only transport."""
    fields(data, 'manifest', 'peer')
    name = identifier(data['manifest'], 'manifest')
    peer = identifier(data['peer'], 'peer')
    manifest_row(db, name)
    document = handoff_document(db, name)
    claim = digest(document)
    existing = db.execute('SELECT document FROM edition_exports WHERE handoff=? AND peer=?',
                          (claim, peer)).fetchone()
    if existing:
        return {'status': 'edition_handoff_present', 'handoff': claim, 'peer': peer,
                'manifest': name, 'document': json.loads(existing['document'])}
    db.execute('INSERT INTO edition_exports VALUES(?,?,?,?)',
               (claim, name, peer, encode(document)))
    return {'status': 'edition_handed_off', 'handoff': claim, 'peer': peer,
            'manifest': name, 'document': document}


def check_handoff(document):
    """Detect accidental tampering or transport damage in one exchange document."""
    require(type(document) is dict, 'invalid_handoff')
    fields(document, 'claim', *HANDOFF_FIELDS)
    require(document['format'] == HANDOFF_FORMAT, 'handoff_format_unsupported')
    body = {key: document[key] for key in HANDOFF_FIELDS}
    require(digest(body) == document['claim'], 'handoff_claim_mismatch')
    require(type(document['plan']) is dict, 'invalid_handoff_field', field='plan')
    fields(document['plan'], 'fingerprint', 'row_count')
    require(type(document['contract']) is dict, 'invalid_handoff_field', field='contract')
    fields(document['contract'], *CONTRACT_FIELDS)
    array(document['rows'], 'rows')
    return document


def check_manifest(db, document, plan, permit):
    """Rebuild the source manifest identity from the document's own evidence."""
    require(document['dataset'] == plan['dataset'], 'handoff_dataset_mismatch')
    source = dataset(db, plan['dataset'])
    require(source['seal'] == document['seal'] == plan['input_seal'], 'handoff_seal_mismatch')
    require(document['plan']['fingerprint'] == plan['fingerprint'], 'handoff_plan_mismatch')
    require(document['plan']['row_count'] == plan['row_count'], 'handoff_plan_mismatch')
    contract = document['contract']
    require(document['edition'] == permit['edition'], 'handoff_edition_mismatch')
    require(contract['scope'] == permit['edition'], 'handoff_edition_mismatch')
    require(contract['issuer'] == permit['issuer'], 'handoff_issuer_mismatch')
    require((contract['stride'], contract['phase']) == (permit['stride'], permit['phase']),
            'handoff_contract_mismatch')
    rebuilt = digest([document['source_job'], document['plan']['fingerprint'], contract,
                      document['predecessor'], document['row_fingerprint']])
    require(rebuilt == document['manifest'], 'handoff_manifest_mismatch')
    require(document['input_rows'] == plan['row_count'], 'handoff_input_count_mismatch')
    require(document['output_rows'] == expected_selected(plan['row_count'], permit),
            'handoff_selection_count_mismatch')


def check_rows(db, document, permit):
    """Re-derive every selected occurrence from this desk's sealed input."""
    rows = document['rows']
    require(len(rows) == document['output_rows'], 'handoff_row_count_mismatch')
    restored = []
    previous = None
    ordinals = set()
    for position, row in enumerate(rows):
        fields(row, 'position', 'key', 'ordinal', 'payload')
        require(row['position'] == position, 'handoff_position_mismatch', position=position)
        key = integer(row['key'], 'key', low=-(2**53-1))
        ordinal = integer(row['ordinal'], 'ordinal', high=document['plan']['row_count']-1)
        text = row['payload']
        require(type(text) is str, 'invalid_handoff_field', field='payload')
        require(ordinal not in ordinals, 'handoff_ordinal_repeated', ordinal=ordinal)
        require(previous is None or (key, ordinal) > previous, 'handoff_not_stable',
                position=position)
        previous = key, ordinal
        ordinals.add(ordinal)
        origin = db.execute('SELECT sort_key,payload FROM input_rows WHERE dataset=? AND ordinal=?',
                            (document['dataset'], ordinal)).fetchone()
        require(origin is not None and (origin['sort_key'], origin['payload']) ==
                (key, encode(text)), 'handoff_origin_mismatch', ordinal=ordinal)
        require(selection(permit, {'ordinal': ordinal}), 'handoff_outside_edition', ordinal=ordinal)
        restored.append({'key': key, 'ordinal': ordinal, 'payload': text})
    stream = hashlib.sha256()
    for row in restored:
        stream.update((encode(row)+'\n').encode('ascii'))
    require(stream.hexdigest() == document['row_fingerprint'], 'handoff_row_fingerprint_mismatch')
    return rows


def adopt(db, data):
    """Commit another desk's committed manifest here under this desk's own permit."""
    fields(data, 'job', 'plan', 'permit', 'worker', 'handoff')
    job = identifier(data['job'], 'job')
    worker = identifier(data['worker'], 'worker')
    plan_name = identifier(data['plan'], 'plan')
    permit_name = identifier(data['permit'], 'permit')
    document = check_handoff(data['handoff'])
    plan = db.execute('SELECT * FROM merge_plans WHERE plan=?', (plan_name,)).fetchone()
    require(plan is not None, 'unknown_plan', plan=plan_name)
    permit = db.execute('SELECT * FROM edition_permits WHERE permit=?', (permit_name,)).fetchone()
    require(permit is not None, 'unknown_permit', permit=permit_name)
    require(permit['dataset'] == plan['dataset'], 'permit_binding_mismatch', permit=permit_name)
    require(permit['worker'] == worker, 'permit_binding_mismatch', permit=permit_name)
    name = identifier(document['manifest'], 'manifest')
    check_manifest(db, document, plan, permit)
    rows = check_rows(db, document, permit)
    present = db.execute('SELECT * FROM edition_manifests WHERE manifest=?', (name,)).fetchone()
    if present:
        require(tuple(present[key] for key in
                ('dataset', 'edition', 'input_seal', 'input_rows', 'output_rows',
                 'row_fingerprint', 'predecessor')) ==
                (document['dataset'], document['edition'], document['seal'],
                 document['input_rows'], document['output_rows'],
                 document['row_fingerprint'], document['predecessor']),
                'handoff_manifest_conflict', manifest=name)
        require(head(db, plan['dataset'], permit['edition']) == name, 'edition_head_moved')
        return {'status': 'edition_recovered', 'manifest': receipt(db, present['job'])}
    require(db.execute('SELECT 1 FROM merge_work WHERE job=?', (job,)).fetchone() is None,
            'job_already_exists', job=job)
    predecessor = head(db, plan['dataset'], permit['edition'])
    require(predecessor == document['predecessor'], 'edition_head_moved', current=predecessor)
    record_published(db, job, plan_name, permit_name, worker, predecessor,
                     document['input_rows'], document['output_rows'])
    db.execute('INSERT INTO edition_manifests VALUES(?,?,?,?,?,?,?,?,?,?)',
               (name, job, document['dataset'], document['edition'], document['seal'],
                encode(document['contract']), document['input_rows'],
                document['output_rows'], document['row_fingerprint'], predecessor))
    db.executemany('INSERT INTO edition_rows VALUES(?,?,?,?,?)', (
        (name, row['position'], row['key'], row['ordinal'], encode(row['payload']))
        for row in rows
    ))
    db.execute('INSERT INTO edition_adoptions VALUES(?,?,?,?)',
               (name, document['source_job'], document['claim'], encode(document)))
    advance_head(db, plan['dataset'], document['edition'], predecessor, name)
    return {'status': 'edition_adopted', 'manifest': receipt(db, job)}
