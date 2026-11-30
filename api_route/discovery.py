"""Versioned API discovery, capability negotiation, and request proof."""

import hashlib
import itertools
import json
import sqlite3
import uuid
from dataclasses import dataclass


class DiscoveryError(ValueError):
    pass


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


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
        CREATE TABLE IF NOT EXISTS list_migrations (
          id TEXT PRIMARY KEY, uid TEXT NOT NULL,
          from_cluster TEXT NOT NULL, delete_rv INTEGER NOT NULL,
          to_cluster TEXT NOT NULL, add_rv INTEGER NOT NULL,
          UNIQUE(uid,from_cluster,to_cluster));
        CREATE TABLE IF NOT EXISTS list_manifests (
          cluster TEXT NOT NULL, resource TEXT NOT NULL, namespace TEXT NOT NULL,
          version TEXT NOT NULL, page_size INTEGER NOT NULL, revision INTEGER NOT NULL,
          object_count INTEGER NOT NULL, page_count INTEGER NOT NULL,
          manifest_digest TEXT NOT NULL, page_digests TEXT NOT NULL,
          PRIMARY KEY(cluster,resource,namespace,version,page_size,revision));
        CREATE TABLE IF NOT EXISTS federated_lists (
          token TEXT PRIMARY KEY, client TEXT NOT NULL, request_id TEXT NOT NULL,
          resource TEXT NOT NULL, namespace TEXT NOT NULL,
          version TEXT NOT NULL, clusters TEXT NOT NULL,
          budget INTEGER NOT NULL, page_size INTEGER NOT NULL,
          cut TEXT, manifests TEXT NOT NULL,
          migrations TEXT NOT NULL, plan TEXT NOT NULL,
          candidates TEXT NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          estimated_cost INTEGER,
          UNIQUE(client,request_id));
        CREATE TABLE IF NOT EXISTS federated_attempts (
          attempt_id TEXT PRIMARY KEY, token TEXT NOT NULL,
          cut TEXT NOT NULL, state TEXT NOT NULL, result TEXT);
        CREATE TABLE IF NOT EXISTS federated_pages (
          attempt_id TEXT NOT NULL, seq INTEGER NOT NULL,
          cluster TEXT NOT NULL, page_receipt TEXT NOT NULL,
          receipt_id TEXT,
          PRIMARY KEY(attempt_id,seq));
        CREATE TABLE IF NOT EXISTS federated_charges (
          token TEXT NOT NULL, receipt_id TEXT NOT NULL,
          PRIMARY KEY(token,receipt_id));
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

    # ------------------------------------------------------------------ #
    # Federated, budgeted resource listings.                              #
    #                                                                     #
    # A logical query fixes client, resource, namespace, API version, the #
    # ordered cluster set and one total page budget. For each candidate   #
    # cut (one revision per cluster) we plan against the native manifest  #
    # only; objects are never fetched during planning. Selection honors   #
    # declared object migrations: a migration is either wholly applied    #
    # (both installed revisions) or wholly skipped (both before).         #
    # ------------------------------------------------------------------ #

    def declare_migration(self, migration_id, uid, from_cluster, delete_rv,
                          to_cluster, add_rv):
        if delete_rv < 1 or add_rv < 1:
            raise DiscoveryError('migration revisions must be positive')
        if from_cluster == to_cluster:
            raise DiscoveryError('migration must cross clusters')
        old = self.db.execute('SELECT * FROM list_migrations WHERE id=?', (migration_id,)).fetchone()
        values = (uid, from_cluster, delete_rv, to_cluster, add_rv)
        if old:
            if (old['uid'], old['from_cluster'], old['delete_rv'],
                    old['to_cluster'], old['add_rv']) != values:
                raise DiscoveryError('migration ID reused with another declaration')
            return
        with self.db:
            self.db.execute('INSERT INTO list_migrations VALUES(?,?,?,?,?,?)',
                            (migration_id, *values))

    def record_list_manifest(self, cluster, revision, resource, namespace, version,
                             page_size, count, page_count, manifest_digest):
        if revision < 1 or page_size < 1 or page_count < 1:
            raise DiscoveryError('positive manifest revision, page count and page size required')
        if count < 0 or page_count < 1:
            raise DiscoveryError('invalid manifest size')
        digests = []
        for n in range(page_count):
            raw = _canonical([manifest_digest, revision, n])
            digests.append(hashlib.sha256(raw.encode()).hexdigest())
        old = self.db.execute(
            'SELECT * FROM list_manifests WHERE cluster=? AND resource=? AND namespace=? '
            'AND version=? AND page_size=? AND revision=?',
            (cluster, resource, namespace, version, page_size, revision)).fetchone()
        values = (count, page_count, manifest_digest, _canonical(digests))
        if old:
            if (old['object_count'], old['page_count'], old['manifest_digest'],
                    old['page_digests']) != values:
                raise DiscoveryError('same manifest revision has conflicting content')
            return
        with self.db:
            self.db.execute('INSERT INTO list_manifests VALUES(?,?,?,?,?,?,?,?,?,?)',
                            (cluster, resource, namespace, version, page_size, revision,
                             *values))

    def _list_eligibility(self, cluster, resource, version):
        sample = self.db.execute(
            'SELECT * FROM discovery_responses WHERE cluster=? ORDER BY revision DESC LIMIT 1',
            (cluster,)).fetchone()
        if not sample:
            return None, 'no discovery sample'
        resources = json.loads(sample['resources'])
        if not sample['complete']:
            return None, f'discovery revision {sample["revision"]} is partial'
        if resource not in resources:
            return None, 'resource absent from complete discovery'
        if version not in resources[resource]:
            return None, 'requested API version absent from discovery'
        if 'list' not in resources[resource][version]:
            return None, 'list operation not advertised'
        return sample['revision'], None

    @staticmethod
    def _migrations_for(migs, clusters, cut):
        installed, set_aside = [], []
        for m in migs:
            src, dst = m['from_cluster'], m['to_cluster']
            if src not in cut or dst not in cut:
                continue  # outside this query's cluster set
            if cut[src] >= m['delete_rv'] and cut[dst] >= m['add_rv']:
                installed.append(m)
            elif cut[src] < m['delete_rv'] and cut[dst] < m['add_rv']:
                set_aside.append(m)
            else:
                raise DiscoveryError(f'migration {m["id"]} only half applied')
        return installed, set_aside

    def _plan_estimates(self, cluster, resource, namespace, version, page_size,
                        revision):
        """Plan one cluster's selected revision from its manifest only.

        Reading the manifest fetches no objects and costs no pages; the
        declared page count is the planning estimate, and execution settles
        the real receipt count separately.
        """
        entry = self.db.execute(
            'SELECT manifest_digest,page_count,object_count FROM list_manifests '
            'WHERE cluster=? AND resource=? AND namespace=? AND version=? '
            'AND page_size=? AND revision=?',
            (cluster, resource, namespace, version, page_size, revision)).fetchone()
        if not entry:
            raise DiscoveryError('list manifest absent for advertised revision')
        return (entry['page_count'],
                {'manifest_digest': entry['manifest_digest'],
                 'declared_pages': entry['page_count'],
                 'object_count': entry['object_count']})

    def negotiate_list(self, client, request_id, resource, namespace, version,
                       clusters, budget, page_size):
        if not clusters or len(clusters) != len(set(clusters)):
            raise DiscoveryError('list requires ordered unique clusters')
        if budget < 1 or page_size < 1:
            raise DiscoveryError('positive budget and page size required')
        db = self.db
        old = db.execute('SELECT * FROM federated_lists WHERE client=? AND request_id=?',
                         (client, request_id)).fetchone()
        payload = (resource, namespace, version, json.dumps(clusters),
                   budget, page_size)
        if old:
            if (old['resource'], old['namespace'], old['version'], old['clusters'],
                    old['budget'], old['page_size']) != payload:
                raise DiscoveryError('request ID reused with a changed list requirement')
            return self._list_public(old)

        # Every cluster must prove real list capability, version and scope.
        for cluster in clusters:
            _rev, reason = self._list_eligibility(cluster, resource, version)
            if reason:
                token = hashlib.sha256(_canonical(
                    [client, request_id, clusters, reason]).encode()).hexdigest()[:32]
                record = {'token': token, 'client': client, 'request_id': request_id,
                          'resource': resource, 'namespace': namespace, 'version': version,
                          'clusters': clusters, 'budget': budget, 'page_size': page_size,
                          'cut': None, 'manifests': {}, 'migrations': [], 'plan': [],
                          'candidates': [], 'estimated_cost': None,
                          'status': 'deferred', 'reason': f'{cluster}: {reason}'}
                self._save_list(record)
                return self._list_public(
                    db.execute('SELECT * FROM federated_lists WHERE token=?', (token,)).fetchone())

        manifests = {}
        for cluster in clusters:
            rows = db.execute(
                'SELECT revision,manifest_digest,page_count,page_digests FROM list_manifests '
                'WHERE cluster=? AND resource=? AND namespace=? AND version=? AND page_size=? '
                'ORDER BY revision',
                (cluster, resource, namespace, version, page_size)).fetchall()
            if not rows:
                raise DiscoveryError(f'no list manifest for {cluster}')
            manifests[cluster] = {r['revision']: dict(r) for r in rows}
        migs = [dict(m) for m in db.execute('SELECT * FROM list_migrations')]

        candidates = []
        for combo in itertools.product(*(sorted(manifests[c]) for c in clusters)):
            cut = dict(zip(clusters, combo))
            try:
                installed, set_aside = self._migrations_for(migs, clusters, cut)
            except DiscoveryError:
                continue
            total = sum(
                self._plan_estimates(cluster, resource, namespace, version,
                                     page_size, cut[cluster])[0]
                for cluster in clusters)
            candidates.append({'cut': cut, 'installed': installed,
                               'set_aside': set_aside, 'estimated': total})
        if not candidates:
            raise DiscoveryError('no legal cut survives declared migrations')

        # Every legal cut that fits the budget is a candidate outcome.  Report
        # only the ones that cannot be raised on a single cluster without
        # exceeding the budget or breaking a migration: i.e. the componentwise
        # non-dominated legal, affordable cuts.  This keeps A3/B1 and A1/B3
        # (neither dominates the other) while dropping A2/B1, and it drops
        # both half-migration cuts entirely rather than as cheap winners.
        # Revisions are compared per cluster; they are never summed.
        affordable = [c for c in candidates if c['estimated'] <= budget]
        delivered = []
        for cand in affordable:
            dominated = any(
                other is not cand
                and all(other['cut'][k] >= cand['cut'][k] for k in clusters)
                and any(other['cut'][k] > cand['cut'][k] for k in clusters)
                for other in affordable)
            if not dominated:
                delivered.append(self._plan_cut(
                    cand, clusters, resource, namespace, version, page_size))

        # "Freshest" is componentwise by the caller's cluster order: the first
        # cluster wins, then the next.  No cross-cluster revision arithmetic.
        delivered.sort(key=lambda c: [c['cut'][k] for k in clusters], reverse=True)

        # Only the first (freshest) delivered cut is executed eagerly; the
        # rest remain available via start_list_attempt by exact cut.
        chosen = delivered[0] if delivered else None
        if chosen:
            status, reason = 'planned', 'freshest maximal legal cut within the page budget'
        else:
            status = 'budget-insufficient'
            need = min((c['estimated'] for c in candidates), default=None)
            reason = f'smallest legal cut needs {need} pages > budget {budget}'

        token = hashlib.sha256(_canonical(
            [client, request_id, resource, namespace, version, clusters, budget,
             page_size, chosen and chosen['cut']]).encode()).hexdigest()[:32]
        record = {'token': token, 'client': client, 'request_id': request_id,
                  'resource': resource, 'namespace': namespace, 'version': version,
                  'clusters': clusters, 'budget': budget, 'page_size': page_size,
                  'cut': chosen['cut'] if chosen else None,
                  'status': status, 'reason': reason,
                  'manifests': chosen['manifests'] if chosen else {},
                  'migrations': chosen['migrations'] if chosen else [],
                  'plan': chosen['plan'] if chosen else [],
                  'candidates': delivered,
                  'estimated_cost': chosen['estimated_cost'] if chosen else None}
        self._save_list(record)
        return self._list_public(
            db.execute('SELECT * FROM federated_lists WHERE token=?', (token,)).fetchone())

    def _plan_cut(self, candidate, clusters, resource, namespace, version, page_size):
        planning, total = {}, 0
        for cluster in clusters:
            rv = candidate['cut'][cluster]
            pages, detail = self._plan_estimates(
                cluster, resource, namespace, version, page_size, rv)
            total += pages
            planning[cluster] = detail
        return {'cut': candidate['cut'],
                'manifests': planning,
                'migrations': candidate['installed'],
                'estimated_cost': total,
                'plan': [{'cluster': cluster,
                          'revision': candidate['cut'][cluster],
                          'manifest_digest': planning[cluster]['manifest_digest'],
                          'estimated_pages': planning[cluster]['declared_pages']}
                         for cluster in clusters]}

    def _save_list(self, record):
        with self.db:
            self.db.execute(
                'INSERT INTO federated_lists VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (record['token'], record['client'], record['request_id'],
                 record['resource'], record['namespace'], record['version'],
                 json.dumps(record['clusters']), record['budget'], record['page_size'],
                 json.dumps(record['cut']) if record['cut'] is not None else None,
                 json.dumps(record['manifests'], sort_keys=True),
                 json.dumps(record['migrations'], sort_keys=True),
                 json.dumps(record['plan'], sort_keys=True),
                 json.dumps(record['candidates'], sort_keys=True),
                 record['status'], record['reason'], record['estimated_cost']))

    def _list_row(self, token):
        row = self.db.execute('SELECT * FROM federated_lists WHERE token=?', (token,)).fetchone()
        if not row:
            raise DiscoveryError('unknown federated list token')
        return row

    def _choose_cut(self, candidates, cut):
        """Pick the candidate for an explicit cut or the freshest delivered one."""
        if cut is not None:
            for entry in candidates:
                if entry['cut'] == cut:
                    return entry['cut']
            return None
        if not candidates:
            return None
        return candidates[0]['cut']

    def _list_public(self, row):
        out = {'token': row['token'], 'client': row['client'],
               'request_id': row['request_id'], 'resource': row['resource'],
               'namespace': row['namespace'], 'version': row['version'],
               'clusters': json.loads(row['clusters']), 'budget': row['budget'],
               'page_size': row['page_size'],
               'cut': json.loads(row['cut']) if row['cut'] else None,
               'manifests': json.loads(row['manifests']),
               'migrations': json.loads(row['migrations']),
               'plan': json.loads(row['plan']),
               'candidates': json.loads(row['candidates']),
               'estimated_cost': row['estimated_cost'],
               'status': row['status'], 'reason': row['reason']}
        attempts = self.db.execute(
            'SELECT * FROM federated_attempts WHERE token=? ORDER BY attempt_id',
            (row['token'],)).fetchall()
        out['attempts'] = [{'attempt_id': a['attempt_id'], 'cut': json.loads(a['cut']),
                            'state': a['state'],
                            'result': json.loads(a['result']) if a['result'] else None}
                           for a in attempts]
        out['charged_pages'] = self.db.execute(
            'SELECT COUNT(*) FROM federated_charges WHERE token=?', (row['token'],)).fetchone()[0]
        # Convenience: surface the selected cut, the latest attempt and its result.
        latest = attempts[-1] if attempts else None
        out['state'] = (latest['state'] if latest
                        else ('planned' if row['cut'] else 'unplanned'))
        out['result'] = json.loads(latest['result']) if latest and latest['result'] else None
        return out

    def _record_attempt(self, token, attempt_id, state, result):
        with self.db:
            self.db.execute('UPDATE federated_attempts SET state=?, result=? WHERE attempt_id=?',
                            (state, json.dumps(result) if result is not None else None,
                             attempt_id))

    def has_page_budget(self, token):
        row = self._list_row(token)
        used = self.db.execute('SELECT COUNT(*) FROM federated_charges WHERE token=?',
                               (token,)).fetchone()[0]
        return used < row['budget']

    def migrations_for_cut(self, cut):
        """The migrations wholly installed by a delivered cut."""
        migs = [dict(m) for m in self.db.execute('SELECT * FROM list_migrations')]
        installed, _set_aside = self._migrations_for(migs, list(cut), cut)
        return installed

    def charge_page(self, token, receipt_id):
        """Atomically debit one page of the query budget for a native receipt."""
        row = self._list_row(token)
        prior = self.db.execute('SELECT 1 FROM federated_charges WHERE token=? AND receipt_id=?',
                                (token, receipt_id)).fetchone()
        if prior:
            return self.db.execute('SELECT COUNT(*) FROM federated_charges WHERE token=?',
                                   (token,)).fetchone()[0]
        used = self.db.execute('SELECT COUNT(*) FROM federated_charges WHERE token=?',
                               (token,)).fetchone()[0]
        if used >= row['budget']:
            raise DiscoveryError('federated page budget exhausted')
        with self.db:
            self.db.execute('INSERT INTO federated_charges VALUES(?,?)', (token, receipt_id))
        return used + 1

    def append_page(self, token, attempt_id, cluster, page_receipt, receipt_id):
        attempt = self.db.execute('SELECT * FROM federated_attempts WHERE attempt_id=?',
                                  (attempt_id,)).fetchone()
        if not attempt or attempt['token'] != token:
            raise DiscoveryError('page recorded against a foreign attempt')
        seq = self.db.execute('SELECT COUNT(*) FROM federated_pages WHERE attempt_id=?',
                              (attempt_id,)).fetchone()[0]
        with self.db:
            self.db.execute('INSERT INTO federated_pages VALUES(?,?,?,?,?)',
                            (attempt_id, seq, cluster, json.dumps(page_receipt), receipt_id))
        return seq

    def attempt_pages(self, attempt_id):
        rows = self.db.execute('SELECT cluster,page_receipt,receipt_id FROM federated_pages '
                               'WHERE attempt_id=? ORDER BY seq', (attempt_id,))
        return [{'cluster': r['cluster'], 'page': json.loads(r['page_receipt']),
                 'receipt_id': r['receipt_id']} for r in rows]

    def finalize_attempt(self, token, attempt_id, result):
        self._record_attempt(token, attempt_id, 'complete' if result.get('complete')
                             else 'incomplete', result)
        return self._list_public(self._list_row(token))

