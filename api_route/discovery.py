"""Versioned API discovery, capability negotiation, and request proof."""

import hashlib
import json
import sqlite3
from dataclasses import dataclass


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
    def __init__(self, db: sqlite3.Connection):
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
        """)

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
