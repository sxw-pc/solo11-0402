"""Versioned API discovery, capability negotiation, and request proof."""

import hashlib
import json
import sqlite3
from dataclasses import dataclass

from .write_leases import LeaseError, WriteLeaseBook, body_digest


class DiscoveryError(ValueError):
    pass


@dataclass(frozen=True)
class Negotiation:
    token: str
    status: str
    reason: str
    revision: int
    version: str | None


class DiscoveryBook:
    def __init__(self, db: sqlite3.Connection, leases: WriteLeaseBook | None = None):
        self.db = db
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS discovery_responses (
          cluster TEXT NOT NULL, revision INTEGER NOT NULL,
          collected_at INTEGER NOT NULL, complete INTEGER NOT NULL,
          resources TEXT NOT NULL, digest TEXT NOT NULL,
          PRIMARY KEY(cluster,revision));
        CREATE TABLE IF NOT EXISTS client_requirements (
          client TEXT NOT NULL, request_id TEXT NOT NULL,
          resource TEXT NOT NULL, operation TEXT NOT NULL,
          acceptable_versions TEXT NOT NULL,
          PRIMARY KEY(client,request_id));
        CREATE TABLE IF NOT EXISTS negotiations (
          token TEXT PRIMARY KEY, client TEXT NOT NULL,
          request_id TEXT NOT NULL, cluster TEXT NOT NULL,
          revision INTEGER NOT NULL, selected_version TEXT,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          UNIQUE(client,request_id,cluster));
        CREATE TABLE IF NOT EXISTS operation_receipts (
          receipt_id TEXT PRIMARY KEY, token TEXT NOT NULL,
          revision INTEGER NOT NULL, server_revision INTEGER NOT NULL,
          business_allowed INTEGER NOT NULL, server_supported INTEGER NOT NULL,
          outcome TEXT NOT NULL, reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS discovery_sessions (
          session_id TEXT PRIMARY KEY, cluster TEXT NOT NULL,
          frozen_revision INTEGER NOT NULL, client TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS write_negotiations (
          token TEXT PRIMARY KEY, client TEXT NOT NULL, request_id TEXT NOT NULL,
          session_id TEXT NOT NULL, cluster TEXT NOT NULL, revision INTEGER NOT NULL,
          resources_json TEXT NOT NULL, operation TEXT NOT NULL,
          selected_version TEXT, body_digest TEXT NOT NULL,
          earliest INTEGER NOT NULL, deadline INTEGER NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          UNIQUE(client,request_id));
        """)
        self.leases = leases if leases is not None else WriteLeaseBook(db)

    # New-lease negotiation binds the frozen discovery version, operation
    # capability, business payload digest, and request window to the *real*
    # issuer promise records. It never turns a bare advertised operation into
    # an executable token: missing promises produce 'pending-lease', not
    # 'unsupported'.
    def negotiate_write(self, client: str, request_id: str, session_id: str,
                        resources: list[str], operation: str,
                        acceptable_versions: list[str], body,
                        earliest: int, deadline: int) -> dict:
        resources = sorted(resources)
        if not resources or len(resources) != len(set(resources)):
            raise DiscoveryError('write negotiation requires unique non-empty resources')
        if not acceptable_versions or len(acceptable_versions) != len(set(acceptable_versions)):
            raise DiscoveryError('write negotiation requires ordered unique versions')
        session = self.db.execute('SELECT * FROM discovery_sessions WHERE session_id=?',
                                  (session_id,)).fetchone()
        if not session or session['client'] != client:
            raise DiscoveryError('client has no frozen discovery session')
        sample = self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? AND revision=?',
                                 (session['cluster'], session['frozen_revision'])).fetchone()
        discovered = json.loads(sample['resources'])
        digest = body_digest(body)
        old = self.db.execute('SELECT * FROM write_negotiations WHERE client=? AND request_id=?',
                              (client, request_id)).fetchone()
        if old:
            if (old['resources_json'], old['operation'], old['body_digest'],
                    old['earliest'], old['deadline'], old['session_id']) != (
                        json.dumps(resources), operation, digest, earliest, deadline, session_id):
                raise DiscoveryError('write request ID reused with changed binding')
            return self._write_negotiation_view(old)        # Capability evidence comes from discovery; authority still comes from
        # the lease promises, never from this version match alone.
        selected, capability_supported = None, True
        for resource in resources:
            variants = discovered.get(resource)
            if variants is None:
                capability_supported = False
                break
            chosen = next((v for v in acceptable_versions
                           if operation in variants.get(v, [])), None)
            if chosen is None:
                capability_supported = False
                break
            if selected is not None and selected != chosen:
                raise DiscoveryError('a whole-group write needs one common API version')
            selected = chosen
        try:
            windows = self.leases.available_windows(
                resources, earliest=earliest, deadline=deadline)
        except LeaseError as exc:
            raise DiscoveryError(str(exc)) from exc
        if not capability_supported:
            status, reason = ('unsupported',
                              'frozen discovery cannot prove the write operation for every resource')
        elif windows:
            status, reason = 'ready', 'lease-backed authorization windows are available'
        else:
            # The issuer may simply be unreachable in a partition: absence of a
            # promise now is not API-unsupported and cannot be forged into one.
            status, reason = 'pending-lease', 'no current promise covers the request window'
        token = hashlib.sha256(
            json.dumps([client, request_id, session_id, resources, operation,
                        acceptable_versions, digest, earliest, deadline], sort_keys=True).encode()
        ).hexdigest()[:24]
        with self.db:
            self.db.execute(
                'INSERT INTO write_negotiations '
                '(token,client,request_id,session_id,cluster,revision,resources_json,'
                'operation,selected_version,body_digest,earliest,deadline,status,reason) '
                'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (token, client, request_id, session_id, session['cluster'],
                 session['frozen_revision'], json.dumps(resources), operation, selected,
                 digest, earliest, deadline, status, reason))
        return self._write_negotiation_view(
            self.db.execute('SELECT * FROM write_negotiations WHERE token=?',
                            (token,)).fetchone())

    def _write_negotiation_view(self, row: sqlite3.Row) -> dict:
        view = dict(row)
        view['resources'] = json.loads(view.pop('resources_json'))
        return view

    def write_negotiation(self, client: str, request_id: str) -> dict:
        row = self.db.execute('SELECT * FROM write_negotiations WHERE client=? AND request_id=?',
                              (client, request_id)).fetchone()
        if not row:
            raise DiscoveryError('write negotiation absent')
        return self._write_negotiation_view(row)

    def sample(self, cluster: str, revision: int, collected_at: int,
               resources: dict, complete: bool):
        if revision < 1:
            raise DiscoveryError('discovery revision must be positive')
        serialized = json.dumps(resources, sort_keys=True)
        digest = hashlib.sha256(serialized.encode()).hexdigest()
        old = self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? AND revision=?',
                              (cluster, revision)).fetchone()
        if old:
            if old['digest'] != digest or old['complete'] != int(complete):
                raise DiscoveryError('same revision has conflicting discovery response')
            return
        maximum = self.db.execute('SELECT MAX(revision) FROM discovery_responses WHERE cluster=?',
                                  (cluster,)).fetchone()[0] or 0
        if revision < maximum:
            raise DiscoveryError('late discovery response cannot become current')
        with self.db:
            self.db.execute('INSERT INTO discovery_responses VALUES (?,?,?,?,?,?)',
                            (cluster, revision, collected_at, int(complete), serialized, digest))

    def session(self, session_id: str, cluster: str, client: str, revision: int):
        sample = self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? AND revision=?',
                                 (cluster, revision)).fetchone()
        if not sample:
            raise DiscoveryError('cannot freeze absent discovery revision')
        existing = self.db.execute('SELECT * FROM discovery_sessions WHERE session_id=?',
                                   (session_id,)).fetchone()
        if existing:
            if (existing['cluster'], existing['frozen_revision'], existing['client']) != (cluster, revision, client):
                raise DiscoveryError('session tried to switch discovery revision')
            return
        with self.db:
            self.db.execute('INSERT INTO discovery_sessions VALUES (?,?,?,?)',
                            (session_id, cluster, revision, client))

    def negotiate(self, client: str, request_id: str, session_id: str,
                  resource: str, operation: str, acceptable_versions: list[str]) -> Negotiation:
        session = self.db.execute('SELECT * FROM discovery_sessions WHERE session_id=?',
                                  (session_id,)).fetchone()
        if not session or session['client'] != client:
            raise DiscoveryError('client has no frozen discovery session')
        sample = self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? AND revision=?',
                                 (session['cluster'], session['frozen_revision'])).fetchone()
        resources = json.loads(sample['resources'])
        variants = resources.get(resource, {})
        selected = next((v for v in acceptable_versions if operation in variants.get(v, [])), None)
        if selected:
            status, reason = 'supported', f'{operation} supported on {selected}'
        elif not sample['complete']:
            status, reason = 'unknown', 'partial discovery cannot prove capability absent'
        elif resource not in resources:
            status, reason = 'unsupported', 'resource absent from complete discovery'
        else:
            status, reason = 'unsupported', 'operation or compatible version unavailable'
        token = hashlib.sha256(f'{client}:{request_id}:{session_id}:{resource}:{operation}:{selected}'.encode()).hexdigest()[:24]
        old = self.db.execute('SELECT * FROM negotiations WHERE client=? AND request_id=? AND cluster=?',
                              (client, request_id, session['cluster'])).fetchone()
        if old:
            if old['token'] != token:
                raise DiscoveryError('request ID reused for another negotiation')
            return Negotiation(old['token'], old['status'], old['reason'], old['revision'], old['selected_version'])
        with self.db:
            self.db.execute('INSERT INTO client_requirements VALUES (?,?,?,?,?)',
                            (client, request_id, resource, operation,
                             json.dumps(acceptable_versions)))
            self.db.execute('INSERT INTO negotiations VALUES (?,?,?,?,?,?,?,?)',
                            (token, client, request_id, session['cluster'], session['frozen_revision'],
                             selected, status, reason))
        return Negotiation(token, status, reason, session['frozen_revision'], selected)

    def execute(self, receipt_id: str, token: str, server_revision: int,
                business_allowed: bool, server_supported: bool) -> dict:
        negotiation = self.db.execute('SELECT * FROM negotiations WHERE token=?', (token,)).fetchone()
        if not negotiation:
            raise DiscoveryError('unknown negotiation token')
        current = self.db.execute('SELECT MAX(revision) FROM discovery_responses WHERE cluster=?',
                                  (negotiation['cluster'],)).fetchone()[0]
        if server_revision != current:
            outcome, reason = 'retry', 'server revision differs from current discovery'
        elif negotiation['status'] == 'unknown':
            outcome, reason = 'retry', 'partial discovery requires fresh sample'
        elif negotiation['status'] != 'supported':
            outcome, reason = 'unsupported', negotiation['reason']
        elif server_revision != negotiation['revision'] and not server_supported:
            outcome, reason = 'retry', 'negotiated capability withdrawn at newer server revision'
        elif not server_supported:
            outcome, reason = 'unsupported', 'server does not support negotiated capability'
        elif not business_allowed:
            outcome, reason = 'business-denied', 'capability supported but business authorization rejected'
        else:
            outcome, reason = 'accepted', 'capability and business authorization both valid'
        old = self.db.execute('SELECT * FROM operation_receipts WHERE receipt_id=?',
                              (receipt_id,)).fetchone()
        if old:
            if old['token'] != token or old['server_revision'] != server_revision:
                raise DiscoveryError('receipt ID reused with another negotiation')
            return dict(old)
        with self.db:
            self.db.execute('INSERT INTO operation_receipts VALUES (?,?,?,?,?,?,?,?)',
                            (receipt_id, token, negotiation['revision'], server_revision,
                             int(business_allowed), int(server_supported), outcome, reason))
        return dict(self.db.execute('SELECT * FROM operation_receipts WHERE receipt_id=?',
                                    (receipt_id,)).fetchone())

    def audit(self, client: str, request_id: str) -> dict:
        row = self.db.execute('SELECT * FROM negotiations WHERE client=? AND request_id=?',
                              (client, request_id)).fetchone()
        if not row:
            raise DiscoveryError('negotiation absent')
        receipts = [dict(r) for r in self.db.execute('SELECT * FROM operation_receipts WHERE token=? ORDER BY receipt_id',
                                                     (row['token'],))]
        return {'negotiation': dict(row), 'receipts': receipts}
