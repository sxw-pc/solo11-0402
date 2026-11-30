"""Finite-lease primary-writer routing.

Persistent issuer promises on one shared integer logical clock, quorum
intersection of half-open promise windows, segmented witnesses, and an event
table that only records authorized whole-group writes.

Invariants implemented here:

* promise windows are half-open ``[start_t, end_t)`` on the unified logical
  clock (no machine-clock inference);
* an issuer cannot promise overlapping windows to *different* writers for one
  resource; overlapping windows for the *same* writer are merged when coverage
  is evaluated, and touching half-open windows do not overlap;
* a writer is authorized for a resource at ``t`` only when a full quorum
  allowed by that resource's immutable contract has every member promising
  the writer at ``t`` - the largest expiry on two tickets never extends a
  certificate, and tickets of different resources cannot be pooled;
* exclusive promises are durable and cannot be revoked or half-updated, so a
  rejected new promise leaves every old promise and derived interval intact;
* apply re-evaluates the real promises at apply time. A negotiated token only
  identifies an immutable request binding; it is never itself authority.

No real consensus, network signatures, or replica synchronization are
simulated - the event table models the authorized write operation itself.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3

MAX_CLOCK = 10
MAX_RESOURCES = 2
MAX_WRITERS = 2
MAX_QUORUMS_PER_RESOURCE = 3
MAX_ISSUERS = 4


class LeaseError(ValueError):
    """Raised when a lease invariant would be violated."""


def body_digest(body) -> str:
    serialized = json.dumps(body, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(serialized.encode('utf-8')).hexdigest()


def _promise_id(issuer, resource, writer, start_t, end_t) -> str:
    raw = f'{issuer}|{resource}|{writer}|{start_t}|{end_t}'
    return 'p-' + hashlib.sha256(raw.encode('utf-8')).hexdigest()[:12]


class WriteLeaseBook:
    """Persistent store of contracts, promises, the clock, and events."""

    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.executescript("""
        CREATE TABLE IF NOT EXISTS lease_contracts (
          resource TEXT PRIMARY KEY,
          quorums_json TEXT NOT NULL,
          registered_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS lease_writers (
          writer TEXT PRIMARY KEY,
          cluster TEXT NOT NULL,
          registered_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS write_promises (
          promise_id TEXT PRIMARY KEY,
          issuer TEXT NOT NULL,
          resource TEXT NOT NULL,
          writer TEXT NOT NULL,
          start_t INTEGER NOT NULL,
          end_t INTEGER NOT NULL,
          recorded_at INTEGER NOT NULL,
          UNIQUE(issuer, resource, writer, start_t, end_t));
        CREATE TABLE IF NOT EXISTS lease_clock (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          now INTEGER NOT NULL);
        INSERT OR IGNORE INTO lease_clock(id, now) VALUES (1, 0);
        CREATE TABLE IF NOT EXISTS write_events (
          write_id TEXT PRIMARY KEY,
          writer TEXT NOT NULL,
          cluster TEXT NOT NULL,
          resources_json TEXT NOT NULL,
          body_digest TEXT NOT NULL,
          applied_at INTEGER NOT NULL,
          witnesses_json TEXT NOT NULL,
          negotiation_token TEXT NOT NULL,
          recorded_at INTEGER NOT NULL);
        """)

    # ------------------------------------------------------------------ clock
    def clock(self) -> int:
        return self.db.execute('SELECT now FROM lease_clock WHERE id = 1').fetchone()[0]

    def advance(self, steps: int = 1) -> int:
        if steps < 1:
            raise LeaseError('logical clock can only advance')
        now = self.clock()
        if now + steps > MAX_CLOCK:
            raise LeaseError(f'clock cannot pass {MAX_CLOCK}')
        with self.db:
            self.db.execute('UPDATE lease_clock SET now = ? WHERE id = 1', (now + steps,))
        return now + steps

    # --------------------------------------------------------------- contracts
    def _contracts(self) -> dict:
        return {row['resource']: json.loads(row['quorums_json'])
                for row in self.db.execute('SELECT * FROM lease_contracts')}

    def has_contract(self, resource: str) -> bool:
        return self.db.execute('SELECT 1 FROM lease_contracts WHERE resource = ?',
                               (resource,)).fetchone() is not None

    def _issuer_universe(self, extra_quorums=()) -> set:
        issuers = set()
        for quorums in self._contracts().values():
            for quorum in quorums:
                issuers.update(quorum)
        for quorum in extra_quorums:
            issuers.update(quorum)
        return issuers

    def register_contract(self, resource: str, quorums) -> None:
        """Register the one immutable authorization contract for a resource."""
        normalized = [tuple(sorted(dict.fromkeys(q))) for q in quorums]
        if not normalized or len(normalized) > MAX_QUORUMS_PER_RESOURCE:
            raise LeaseError('each resource contract lists 1..%d allowed quorums'
                             % MAX_QUORUMS_PER_RESOURCE)
        if any(not q for q in normalized):
            raise LeaseError('quorum sets must be non-empty')
        for i in range(len(normalized)):
            for j in range(i + 1, len(normalized)):
                if not (set(normalized[i]) & set(normalized[j])):
                    raise LeaseError('any two allowed quorums must intersect')
        existing = [r for r in self.db.execute('SELECT resource FROM lease_contracts')]
        if not self.has_contract(resource) and len(existing) >= MAX_RESOURCES:
            raise LeaseError(f'at most {MAX_RESOURCES} resources are in scope')
        if len(self._issuer_universe(normalized)) > MAX_ISSUERS:
            raise LeaseError(f'at most {MAX_ISSUERS} issuers are in scope')
        payload = json.dumps(normalized)
        old = self.db.execute('SELECT * FROM lease_contracts WHERE resource = ?',
                              (resource,)).fetchone()
        if old:
            if old['quorums_json'] != payload:
                raise LeaseError('authorization contract replacement is not supported')
            return
        with self.db:
            self.db.execute('INSERT INTO lease_contracts VALUES (?,?,?)',
                            (resource, payload, self.clock()))

    def register_writer(self, writer: str, cluster: str) -> None:
        if not writer or not cluster:
            raise LeaseError('writer and target cluster are required')
        old = self.db.execute('SELECT * FROM lease_writers WHERE writer = ?',
                              (writer,)).fetchone()
        if old:
            if old['cluster'] != cluster:
                raise LeaseError('writer target cluster cannot be reassigned')
            return
        count = self.db.execute('SELECT COUNT(*) FROM lease_writers').fetchone()[0]
        if count >= MAX_WRITERS:
            raise LeaseError(f'at most {MAX_WRITERS} primary writers are in scope')
        with self.db:
            self.db.execute('INSERT INTO lease_writers VALUES (?,?,?)',
                            (writer, cluster, self.clock()))

    # ---------------------------------------------------------------- promises
    def promise(self, issuer: str, resource: str, writer: str,
                start_t: int, end_t: int) -> dict:
        """Record one exclusive issuer promise for a half-open window."""
        if not self.has_contract(resource):
            raise LeaseError(f'no authorization contract registered for {resource}')
        if issuer not in self._issuer_universe():
            raise LeaseError(f'unknown issuer {issuer}')
        if not self.db.execute('SELECT 1 FROM lease_writers WHERE writer = ?',
                               (writer,)).fetchone():
            raise LeaseError(f'unknown primary writer {writer}')
        if not (0 <= start_t < end_t <= MAX_CLOCK):
            raise LeaseError(f'window must satisfy 0 <= start < end <= {MAX_CLOCK}')
        pid = _promise_id(issuer, resource, writer, start_t, end_t)
        duplicate = self.db.execute('SELECT * FROM write_promises WHERE promise_id = ?',
                                    (pid,)).fetchone()
        if duplicate:
            return dict(duplicate)
        # Reject only windows promised to a *different* writer. All checks run
        # before the insert, so rejection mutates nothing.
        conflicts = self.db.execute(
            'SELECT * FROM write_promises WHERE issuer = ? AND resource = ? AND writer <> ?',
            (issuer, resource, writer)).fetchall()
        for row in conflicts:
            if start_t < row['end_t'] and row['start_t'] < end_t:
                raise LeaseError(
                    f'issuer {issuer} already promised {resource} to {row["writer"]} on '
                    f'[{row["start_t"]},{row["end_t"]}); overlapping window for {writer} rejected')
        with self.db:
            self.db.execute('INSERT INTO write_promises VALUES (?,?,?,?,?,?,?)',
                            (pid, issuer, resource, writer, start_t, end_t, self.clock()))
        return dict(self.db.execute('SELECT * FROM write_promises WHERE promise_id = ?',
                                    (pid,)).fetchone())

    def announce_revocation(self, issuer: str, resource: str, writer: str,
                            start_t: int, end_t: int) -> None:
        """Revocation announcements cannot cancel exclusive promises."""
        existing = self.db.execute(
            'SELECT 1 FROM write_promises WHERE issuer = ? AND resource = ? AND writer = ? '
            'AND start_t < ? AND end_t > ?',
            (issuer, resource, writer, end_t, start_t)).fetchone()
        if existing:
            raise LeaseError('a revocation announcement cannot cancel an exclusive promise')
        raise LeaseError('exclusive promises are immutable; nothing to revoke')

    def promises(self, resource: str | None = None, writer: str | None = None) -> list[dict]:
        sql = 'SELECT * FROM write_promises'
        clauses, params = [], []
        if resource is not None:
            clauses.append('resource = ?'); params.append(resource)
        if writer is not None:
            clauses.append('writer = ?'); params.append(writer)
        if clauses:
            sql += ' WHERE ' + ' AND '.join(clauses)
        sql += ' ORDER BY resource, writer, start_t, issuer'
        return [dict(r) for r in self.db.execute(sql, params)]

    # ------------------------------------------------------------- coverage
    def _point_witness(self, resource: str, writer: str, t: int,
                       preloaded: list, contract_quorums: list) -> list[dict]:
        """Every allowed quorum whose members all promise writer at t."""
        active = [p for p in preloaded
                  if p['resource'] == resource and p['writer'] == writer
                  and p['start_t'] <= t < p['end_t']]
        satisfied = []
        for quorum in contract_quorums:
            members = []
            for issuer in quorum:
                issuer_promises = [p for p in active if p['issuer'] == issuer]
                if not issuer_promises:
                    members = None
                    break
                members.append(issuer_promises)
            if members is not None:
                satisfied.append({'quorum': list(quorum), 'members': members})
        return satisfied

    @staticmethod
    def _public_witness(raw: dict, resources: tuple) -> dict:
        out = {}
        for resource in resources:
            out[resource] = []
            for sat in raw[resource]:
                promises = [
                    {'promise_id': p['promise_id'], 'issuer': p['issuer'],
                     'resource': p['resource'], 'writer': p['writer'],
                     'start_t': p['start_t'], 'end_t': p['end_t']}
                    for issuer_promises in sat['members'] for p in issuer_promises]
                out[resource].append({'quorum': sat['quorum'], 'promises': promises})
        return out

    def _sweep(self, resources: tuple, writer: str, lo: int, hi: int) -> list[dict]:
        """Point-wise sweep returning maximal legal intervals with segments."""
        resource_set = set(resources)
        loaded = [dict(r) for r in self.db.execute(
            'SELECT * FROM write_promises WHERE writer = ?', (writer,)).fetchall()]
        preloaded = [row for row in loaded if row['resource'] in resource_set]
        contracts = {r['resource']: json.loads(r['quorums_json'])
                     for r in self.db.execute('SELECT * FROM lease_contracts').fetchall()}
        elementary = []
        current = None
        for t in range(lo, hi):
            raw, covered = {}, True
            for resource in resources:
                sat = self._point_witness(resource, writer, t, preloaded,
                                          contracts[resource])
                if not sat:
                    covered = False
                    break
                raw[resource] = sat
            if not covered:
                # A coverage hole closes the current segment; it must not erase
                # the elementary segment accumulated before the hole.
                if current is not None:
                    elementary.append(current)
                current = None
                continue
            key = json.dumps(raw, sort_keys=True, default=str)
            if current is None or current['key'] != key:
                if current is not None:
                    elementary.append(current)
                current = {'start': t, 'end': t + 1, 'key': key, 'raw': raw}
            else:
                current['end'] = t + 1
        if current is not None:
            elementary.append(current)
        # Adjacent elementary segments stay in one maximal interval even when
        # the supporting quorum changes (the witness switch is preserved).
        intervals = []
        for segment in elementary:
            public = {'start': segment['start'], 'end': segment['end'],
                      'witnesses': self._public_witness(segment['raw'], resources)}
            if intervals and intervals[-1]['end'] == segment['start']:
                intervals[-1]['end'] = segment['end']
                intervals[-1]['segments'].append(public)
            else:
                intervals.append({'start': segment['start'], 'end': segment['end'],
                                  'segments': [public]})
        return intervals

    def resource_intervals(self, resource: str, writer: str | None = None) -> dict:
        """Per-writer maximal authorized intervals for one resource, clock 0..10."""
        writers = ([writer] if writer else
                   [r['writer'] for r in self.db.execute('SELECT writer FROM lease_writers')])
        return {w: self._sweep((resource,), w, 0, MAX_CLOCK + 1) for w in writers}

    def available_windows(self, resources, *, writer: str | None = None,
                          earliest: int = 0, deadline: int = MAX_CLOCK) -> list[dict]:
        """All maximal joint legal windows for a whole-group write request."""
        resources = tuple(sorted(resources))
        if not resources:
            raise LeaseError('a write request names at least one resource')
        for resource in resources:
            if not self.has_contract(resource):
                raise LeaseError(f'no authorization contract registered for {resource}')
        if not (0 <= earliest < deadline <= MAX_CLOCK):
            raise LeaseError(f'request window must satisfy 0 <= earliest < deadline <= {MAX_CLOCK}')
        writers = ([writer] if writer else
                   [r['writer'] for r in self.db.execute('SELECT writer FROM lease_writers')])
        windows = []
        for candidate in writers:
            for interval in self._sweep(resources, candidate, earliest, deadline):
                windows.append({'writer': candidate, **interval})
        windows.sort(key=lambda w: (w['start'], w['writer']))
        return windows

    # ------------------------------------------------------------------ events
    def _receipt(self, row: sqlite3.Row, replayed: bool) -> dict:
        receipt = {
            'write_id': row['write_id'],
            'writer': row['writer'],
            'cluster': row['cluster'],
            'resources': json.loads(row['resources_json']),
            'body_digest': row['body_digest'],
            'applied_at': row['applied_at'],
            'witnesses': json.loads(row['witnesses_json']),
            'negotiation_token': row['negotiation_token'],
            'outcome': 'replayed' if replayed else 'applied',
            'reason': ('original event returned; no duplicate append' if replayed else
                       'whole-group write appended to the target cluster event table'),
        }
        return receipt

    def apply_write(self, write_id: str, writer: str, resources, body_digest_value: str,
                    apply_time: int, negotiation_token: str,
                    business_allowed: bool, capability_supported: bool) -> dict:
        resources = tuple(sorted(resources))
        existing = self.db.execute('SELECT * FROM write_events WHERE write_id = ?',
                                   (write_id,)).fetchone()
        if existing:
            # A logical write identity is immutable: same identity resend takes
            # the original effect; any changed binding is rejected.
            stored = (existing['writer'], existing['resources_json'],
                      existing['body_digest'], existing['applied_at'])
            sent = (writer, json.dumps(list(resources)), body_digest_value, apply_time)
            if stored != sent:
                raise LeaseError('write identity reused with changed writer, resources, body, or apply time')
            return self._receipt(existing, replayed=True)
        # Everything below is evaluated for a brand-new write, so no cached
        # window or token can authorize out-of-bounds execution.
        if apply_time != self.clock():
            raise LeaseError(
                f'apply time {apply_time} is not the current logical clock {self.clock()}')
        if not capability_supported:
            raise LeaseError('frozen discovery does not support the negotiated write operation')
        if not business_allowed:
            raise LeaseError('business authorization rejected the write')
        registered = self.db.execute('SELECT * FROM lease_writers WHERE writer = ?',
                                     (writer,)).fetchone()
        if not registered:
            raise LeaseError(f'unknown primary writer {writer}')
        witnesses = {}
        contracts = {r['resource']: json.loads(r['quorums_json'])
                     for r in self.db.execute('SELECT * FROM lease_contracts').fetchall()}
        for resource in resources:
            preloaded = [dict(r) for r in self.db.execute(
                'SELECT * FROM write_promises WHERE resource = ? AND writer = ?',
                (resource, writer)).fetchall()]
            satisfied = self._point_witness(resource, writer, apply_time, preloaded,
                                            contracts[resource])
            if not satisfied:
                raise LeaseError(
                    f'writer {writer} holds no complete quorum for {resource} at t={apply_time}')
            witnesses[resource] = self._public_witness({resource: satisfied}, (resource,))[resource]
        # Single insert: the whole group is appended atomically, or nothing is.
        with self.db:
            self.db.execute(
                'INSERT INTO write_events VALUES (?,?,?,?,?,?,?,?,?)',
                (write_id, writer, registered['cluster'], json.dumps(list(resources)),
                 body_digest_value, apply_time, json.dumps(witnesses, sort_keys=True),
                 negotiation_token, self.clock()))
        return self._receipt(
            self.db.execute('SELECT * FROM write_events WHERE write_id = ?',
                            (write_id,)).fetchone(), replayed=False)

    def event(self, write_id: str) -> dict | None:
        row = self.db.execute('SELECT * FROM write_events WHERE write_id = ?',
                              (write_id,)).fetchone()
        if not row:
            return None
        result = dict(row)
        result['resources'] = json.loads(result.pop('resources_json'))
        result['witnesses'] = json.loads(result.pop('witnesses_json'))
        return result

    def events(self) -> list[dict]:
        rows = self.db.execute('SELECT * FROM write_events ORDER BY applied_at, write_id').fetchall()
        return [self.event(r['write_id']) for r in rows]
