"""Build checked merge plans and reserve scratch space for authorized editions."""
from .intake import dataset, members
from .wire import array, digest, fields, identifier, integer, require

SCHEMA = '''
CREATE TABLE IF NOT EXISTS merge_plans (
  plan TEXT PRIMARY KEY, dataset TEXT NOT NULL REFERENCES datasets(dataset),
  input_seal TEXT NOT NULL, fingerprint TEXT NOT NULL, row_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS plan_runs (
  plan TEXT NOT NULL REFERENCES merge_plans(plan), run TEXT NOT NULL,
  fingerprint TEXT NOT NULL, row_count INTEGER NOT NULL, PRIMARY KEY(plan,run)
);
CREATE TABLE IF NOT EXISTS merge_work (
  job TEXT PRIMARY KEY, plan TEXT NOT NULL REFERENCES merge_plans(plan),
  permit TEXT NOT NULL REFERENCES edition_permits(permit), worker TEXT NOT NULL,
  base_edition TEXT, reserved INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0,
  visited INTEGER NOT NULL DEFAULT 0, kept INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL CHECK(state IN ('working','ready','published','cancelled')),
  last_key INTEGER, last_ordinal INTEGER
);
CREATE TABLE IF NOT EXISTS run_positions (
  job TEXT NOT NULL REFERENCES merge_work(job), run TEXT NOT NULL,
  next_offset INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(job,run)
);
CREATE TABLE IF NOT EXISTS spill_chunks (
  job TEXT NOT NULL REFERENCES merge_work(job), chunk INTEGER NOT NULL,
  first_position INTEGER NOT NULL, rows INTEGER NOT NULL, visited INTEGER NOT NULL,
  charged_bytes INTEGER NOT NULL, fingerprint TEXT NOT NULL, PRIMARY KEY(job,chunk)
);
CREATE TABLE IF NOT EXISTS spill_rows (
  job TEXT NOT NULL, chunk INTEGER NOT NULL, position INTEGER NOT NULL,
  sort_key INTEGER NOT NULL, ordinal INTEGER NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(job,position), UNIQUE(job,ordinal),
  FOREIGN KEY(job,chunk) REFERENCES spill_chunks(job,chunk)
);
'''


def plan(db, data):
    fields(data, 'plan', 'dataset', 'seal', 'runs')
    name = identifier(data['plan'], 'plan')
    source = dataset(db, data['dataset'])
    require(source['seal'] and source['seal'] == data['seal'], 'plan_seal_mismatch')
    listed = [identifier(item, 'run') for item in array(data['runs'], 'runs')]
    require(len(set(listed)) == len(listed), 'plan_repeated_run')
    manifest = members(db, source['dataset'])
    actual = {row['run'] for row in manifest}
    specified = set(listed)
    require(actual == specified, 'plan_coverage_mismatch', missing=sorted(actual-specified),
            extra=sorted(specified-actual))
    mark = digest([source['seal'], manifest])
    existing = db.execute('SELECT fingerprint FROM merge_plans WHERE plan=?', (name,)).fetchone()
    if existing:
        require(existing[0] == mark, 'immutable_plan_conflict', plan=name)
        return {'status': 'plan_present', 'plan': name, 'fingerprint': mark}
    db.execute('INSERT INTO merge_plans VALUES(?,?,?,?,?)',
               (name, source['dataset'], source['seal'], mark, source['rows_expected']))
    db.executemany('INSERT INTO plan_runs VALUES(?,?,?,?)', (
        (name, row['run'], row['fingerprint'], row['row_count']) for row in manifest
    ))
    return {'status': 'plan_checked', 'plan': name, 'fingerprint': mark,
            'input_rows': source['rows_expected']}


def work(db, name, worker):
    name = identifier(name, 'job')
    worker = identifier(worker, 'worker')
    row = db.execute('SELECT * FROM merge_work WHERE job=?', (name,)).fetchone()
    require(row is not None, 'unknown_job', job=name)
    require(row['worker'] == worker, 'wrong_worker', job=name)
    return row


def head(db, dataset_name, edition):
    """Return the manifest currently heading one edition line, or None."""
    row = db.execute('SELECT manifest FROM edition_heads WHERE dataset=? AND edition=?',
                     (dataset_name, edition)).fetchone()
    return row[0] if row else None


def advance_head(db, dataset_name, edition, predecessor, manifest):
    """Move one edition head, refusing any base other than the committed head."""
    current = head(db, dataset_name, edition)
    require(current == predecessor, 'edition_head_moved', current=current)
    db.execute('''INSERT INTO edition_heads VALUES(?,?,?) ON CONFLICT(dataset,edition)
                  DO UPDATE SET manifest=excluded.manifest''', (dataset_name, edition, manifest))
    return manifest


def record_published(db, job, plan_name, permit_name, worker, predecessor, visited, kept):
    """Record a publication that was committed elsewhere and adopted here."""
    db.execute('''INSERT INTO merge_work(job,plan,permit,worker,base_edition,reserved,used,
                  visited,kept,state) VALUES(?,?,?,?,?,0,0,?,?, 'published')''',
               (job, plan_name, permit_name, worker, predecessor, visited, kept))


def release(db, name):
    """Reclaim a published job's scratch reservation and close it."""
    clear_spill(db, name)
    db.execute("UPDATE merge_work SET state='published' WHERE job=?", (name,))


def reserve_space(db, dataset_name, requested, own=0):
    source = dataset(db, dataset_name)
    outstanding, = db.execute('''
      SELECT COALESCE(SUM(w.reserved),0) FROM merge_work w JOIN merge_plans p USING(plan)
      WHERE p.dataset=? AND w.state IN ('working','ready')
    ''', (dataset_name,)).fetchone()
    available = source['spill_ceiling'] - outstanding + own
    require(requested <= available, 'workspace_ceiling', available=available, requested=requested)


def start(db, data):
    fields(data, 'job', 'plan', 'permit', 'worker', 'reservation')
    name = identifier(data['job'], 'job')
    worker = identifier(data['worker'], 'worker')
    plan_name = identifier(data['plan'], 'plan')
    permit_name = identifier(data['permit'], 'permit')
    reserved = integer(data['reservation'], 'reservation', high=100_000_000)
    selected = db.execute('SELECT * FROM merge_plans WHERE plan=?', (plan_name,)).fetchone()
    require(selected is not None, 'unknown_plan', plan=plan_name)
    permit = db.execute('SELECT * FROM edition_permits WHERE permit=?', (permit_name,)).fetchone()
    require(permit and permit['dataset'] == selected['dataset'] and permit['worker'] == worker,
            'permit_binding_mismatch', permit=permit_name)
    old = db.execute('SELECT worker,plan,permit FROM merge_work WHERE job=?', (name,)).fetchone()
    require(old is None, 'job_already_exists', job=name)
    reserve_space(db, selected['dataset'], reserved)
    base = head(db, selected['dataset'], permit['edition'])
    state = 'ready' if selected['row_count'] == 0 else 'working'
    db.execute('''INSERT INTO merge_work(job,plan,permit,worker,base_edition,reserved,state)
                  VALUES(?,?,?,?,?,?,?)''', (name, plan_name, permit_name, worker,
                                             base, reserved, state))
    db.execute('INSERT INTO run_positions(job,run) SELECT ?,run FROM plan_runs WHERE plan=?',
               (name, plan_name))
    return {'status': 'merge_started', 'job': name, 'state': state,
            'edition': permit['edition'], 'base_edition': base, 'reserved': reserved}


def resize(db, data):
    fields(data, 'job', 'worker', 'reservation')
    job = work(db, data['job'], data['worker'])
    requested = integer(data['reservation'], 'reservation', high=100_000_000)
    require(job['state'] in ('working', 'ready'), 'job_closed', state=job['state'])
    require(requested >= job['used'], 'reservation_below_spill', charged=job['used'])
    source, = db.execute('SELECT dataset FROM merge_plans WHERE plan=?', (job['plan'],)).fetchone()
    reserve_space(db, source, requested, own=job['reserved'])
    db.execute('UPDATE merge_work SET reserved=? WHERE job=?', (requested, job['job']))
    return {'status': 'reservation_changed', 'job': job['job'], 'reserved': requested}


def clear_spill(db, name):
    db.execute('DELETE FROM spill_rows WHERE job=?', (name,))
    db.execute('DELETE FROM spill_chunks WHERE job=?', (name,))
    db.execute('UPDATE merge_work SET reserved=0,used=0 WHERE job=?', (name,))


def cancel(db, data):
    fields(data, 'job', 'worker')
    job = work(db, data['job'], data['worker'])
    require(job['state'] != 'published', 'edition_already_published')
    if job['state'] == 'cancelled':
        return {'status': 'merge_cancelled', 'job': job['job']}
    clear_spill(db, job['job'])
    db.execute("UPDATE merge_work SET state='cancelled' WHERE job=?", (job['job'],))
    return {'status': 'merge_cancelled', 'job': job['job']}
