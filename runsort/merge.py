"""Advance a merge by whole transactional chunks using one head per input run."""
import heapq

from .intake import next_row
from .plans import work
from .wire import digest, encode, fields, integer, require


def selection(permit, row):
    return permit['edition'] == 'full' or row['ordinal'] % permit['stride'] == permit['phase']


def heap_entry(row, run):
    return row['key'], row['ordinal'], run, row


def load_frontier(db, plan, job):
    offsets = {}
    bounds = {}
    heap = []
    cursor = db.execute('''SELECT p.run,p.fingerprint,p.row_count,c.next_offset,
                                 r.fingerprint AS observed_fingerprint,r.row_count AS observed_count
                          FROM plan_runs p LEFT JOIN run_positions c ON c.run=p.run AND c.job=?
                          LEFT JOIN input_runs r ON r.run=p.run AND r.dataset=? WHERE p.plan=?''',
                        (job['job'], plan['dataset'], job['plan']))
    for pin in cursor:
        run = pin['run']
        count = pin['row_count']
        offset = pin['next_offset']
        require(type(offset) is int and 0 <= offset <= count, 'invalid_run_position', run=run)
        require((pin['fingerprint'], count) == (pin['observed_fingerprint'], pin['observed_count']),
                'plan_run_drift', run=run)
        bounds[run] = count
        offsets[run] = offset
        enqueue(db, heap, plan['dataset'], run, offset, count)
    require(sum(offsets.values()) == job['visited'], 'checkpoint_count_mismatch')
    require(sum(bounds.values()) == plan['row_count'], 'plan_count_mismatch')
    return heap, offsets, bounds


def enqueue(db, heap, dataset, run, offset, count):
    if offset < count:
        row = next_row(db, dataset, run, offset)
        require(row is not None, 'missing_run_row', run=run, offset=offset)
        heapq.heappush(heap, heap_entry(row, run))


def charge(row):
    return len(encode(row)) + 1


def step(db, data):
    fields(data, 'job', 'worker', 'limit')
    job = work(db, data['job'], data['worker'])
    limit = integer(data['limit'], 'limit', 1, 1000)
    require(job['state'] in ('working', 'ready'), 'job_closed', state=job['state'])
    if job['state'] == 'ready':
        return {'status': 'merge_ready', 'job': job['job'], 'visited': job['visited'],
                'kept': job['kept'], 'charged': job['used']}
    plan = db.execute('SELECT * FROM merge_plans WHERE plan=?', (job['plan'],)).fetchone()
    permit = db.execute('SELECT * FROM edition_permits WHERE permit=?', (job['permit'],)).fetchone()
    heap, offsets, bounds = load_frontier(db, plan, job)
    last = (job['last_key'], job['last_ordinal']) if job['visited'] else None
    output = []
    consumed = 0
    charged = 0
    while heap and consumed < limit:
        key, ordinal, run, row = heapq.heappop(heap)
        require(last is None or last < (key, ordinal), 'merge_order_drift', ordinal=ordinal)
        if selection(permit, row):
            charged += charge(row)
            require(job['used'] + charged <= job['reserved'], 'spill_blocked',
                    job=job['job'], committed_bytes=job['used'],
                    required_at_least=job['used'] + charged, committed_visited=job['visited'])
            output.append(row)
        offsets[run] += 1
        enqueue(db, heap, plan['dataset'], run, offsets[run], bounds[run])
        last = key, ordinal
        consumed += 1
    require(consumed > 0, 'merge_frontier_empty_early')
    consumed_total = job['visited'] + consumed
    kept_total = job['kept'] + len(output)
    state = 'working' if heap else 'ready'
    require(bool(heap) == (consumed_total < plan['row_count']), 'merge_terminal_count_mismatch')
    persist_step(db, job, offsets, output, consumed, charged, last, state)
    return {'status': 'merge_ready' if state == 'ready' else 'merge_advanced', 'job': job['job'],
            'visited': consumed_total, 'kept': kept_total, 'charged': job['used'] + charged}


def persist_step(db, job, offsets, output, consumed, charged, last, state):
    name = job['job']
    chunk, = db.execute('SELECT COALESCE(MAX(chunk),0)+1 FROM spill_chunks WHERE job=?',
                        (name,)).fetchone()
    first = job['kept']
    db.execute('INSERT INTO spill_chunks VALUES(?,?,?,?,?,?,?)',
               (name, chunk, first, len(output), consumed, charged, digest(output)))
    db.executemany('INSERT INTO spill_rows VALUES(?,?,?,?,?,?)', (
        (name, chunk, position, row['key'], row['ordinal'], encode(row['payload']))
        for position, row in enumerate(output, first)
    ))
    db.executemany('UPDATE run_positions SET next_offset=? WHERE job=? AND run=?', (
        (offset, name, run) for run, offset in offsets.items()
    ))
    db.execute('''UPDATE merge_work SET used=used+?,visited=visited+?,kept=kept+?,
                  last_key=?,last_ordinal=?,state=? WHERE job=?''',
               (charged, consumed, len(output), *last, state, name))
