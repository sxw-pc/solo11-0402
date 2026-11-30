"""Native single-cluster immutable snapshots and opaque continuation pages.

This producer does not select a federated cut or account for a global budget.
"""
import hashlib
import json
import sqlite3
from .discovery import DiscoveryError


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


class PagedService:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.executescript("""
        CREATE TABLE IF NOT EXISTS page_snapshots(
          cluster TEXT, rv INTEGER, resource TEXT, namespace TEXT,
          objects TEXT, digest TEXT, PRIMARY KEY(cluster,rv,resource,namespace));
        CREATE TABLE IF NOT EXISTS page_floors(cluster TEXT PRIMARY KEY, floor INTEGER);
        CREATE TABLE IF NOT EXISTS page_contexts(
          id TEXT PRIMARY KEY, client TEXT, cluster TEXT, rv INTEGER,
          resource TEXT, namespace TEXT, version TEXT, limit_n INTEGER);
        CREATE TABLE IF NOT EXISTS page_cursors(id TEXT PRIMARY KEY, context TEXT, offset_n INTEGER);
        CREATE TABLE IF NOT EXISTS native_page_receipts(
          id TEXT PRIMARY KEY, request TEXT, response TEXT);
        """)

    def snapshot(self, cluster, rv, resource, namespace, objects):
        if rv < 1 or any(not isinstance(x.get('uid'), str) for x in objects):
            raise DiscoveryError('positive data revision and object UID required')
        if len({x['uid'] for x in objects}) != len(objects):
            raise DiscoveryError('duplicate UID in one snapshot')
        raw = canonical(sorted(objects, key=lambda x: x['uid']))
        digest = hashlib.sha256(raw.encode()).hexdigest()
        old = self.db.execute('SELECT digest FROM page_snapshots WHERE cluster=? AND rv=? AND resource=? AND namespace=?',
                              (cluster, rv, resource, namespace)).fetchone()
        if old and old['digest'] != digest:
            raise DiscoveryError('immutable snapshot conflict')
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO page_snapshots VALUES(?,?,?,?,?,?)',
                            (cluster, rv, resource, namespace, raw, digest))
        return digest

    def floor(self, cluster, rv):
        old = self.db.execute('SELECT floor FROM page_floors WHERE cluster=?', (cluster,)).fetchone()
        if rv < 1 or old and rv < old['floor']:
            raise DiscoveryError('retention floor cannot decrease')
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO page_floors VALUES(?,?)', (cluster, rv))

    def floor_of(self, cluster):
        row = self.db.execute('SELECT floor FROM page_floors WHERE cluster=?', (cluster,)).fetchone()
        return row['floor'] if row else None

    def manifest(self, cluster, resource, namespace, limit):
        if limit < 1:
            raise DiscoveryError('positive page size required')
        rows = self.db.execute('SELECT rv,objects,digest FROM page_snapshots WHERE cluster=? AND resource=? AND namespace=? ORDER BY rv',
                               (cluster, resource, namespace))
        return [dict(rv=r['rv'], count=len(json.loads(r['objects'])),
                     pages=max(1, (len(json.loads(r['objects'])) + limit - 1)//limit),
                     digest=r['digest']) for r in rows]

    def open(self, context, client, cluster, rv, resource, namespace, version, limit):
        values = (client, cluster, rv, resource, namespace, version, limit)
        old = self.db.execute('SELECT * FROM page_contexts WHERE id=?', (context,)).fetchone()
        if old:
            if tuple(old[k] for k in ('client','cluster','rv','resource','namespace','version','limit_n')) != values:
                raise DiscoveryError('context identity changed')
            return context
        if limit < 1 or not self.db.execute('SELECT 1 FROM page_snapshots WHERE cluster=? AND rv=? AND resource=? AND namespace=?',
                                          (cluster,rv,resource,namespace)).fetchone():
            raise DiscoveryError('snapshot absent or limit invalid')
        with self.db:
            self.db.execute('INSERT INTO page_contexts VALUES(?,?,?,?,?,?,?,?)', (context,*values))
        return context

    def fetch(self, receipt_id, client, context, cursor=None):
        request = canonical([client, context, cursor])
        old = self.db.execute('SELECT * FROM native_page_receipts WHERE id=?', (receipt_id,)).fetchone()
        if old:
            if old['request'] != request:
                raise DiscoveryError('fetch identity changed')
            return json.loads(old['response'])
        ctx = self.db.execute('SELECT * FROM page_contexts WHERE id=?', (context,)).fetchone()
        if not ctx or ctx['client'] != client:
            raise DiscoveryError('context belongs to another client or is absent')
        offset = 0
        if cursor is not None:
            row = self.db.execute('SELECT * FROM page_cursors WHERE id=?', (cursor,)).fetchone()
            if not row or row['context'] != context:
                raise DiscoveryError('cursor belongs to another context')
            offset = row['offset_n']
        floor = self.db.execute('SELECT floor FROM page_floors WHERE cluster=?', (ctx['cluster'],)).fetchone()
        response = dict(context=context, cluster=ctx['cluster'], rv=ctx['rv'],
                        client=client, resource=ctx['resource'], namespace=ctx['namespace'],
                        version=ctx['version'], cursor=cursor, cost=1)
        with self.db:
            if floor and ctx['rv'] < floor['floor']:
                response.update(status='expired', objects=[], next=None)
            else:
                snap = self.db.execute('SELECT * FROM page_snapshots WHERE cluster=? AND rv=? AND resource=? AND namespace=?',
                                       (ctx['cluster'],ctx['rv'],ctx['resource'],ctx['namespace'])).fetchone()
                objects = json.loads(snap['objects'])
                part = objects[offset:offset+ctx['limit_n']]
                end = offset + len(part)
                next_cursor = None
                if end < len(objects):
                    next_cursor = hashlib.sha256(canonical([context,end]).encode()).hexdigest()
                    self.db.execute('INSERT OR IGNORE INTO page_cursors VALUES(?,?,?)',
                                    (next_cursor, context, end))
                response.update(status='page', objects=part, next=next_cursor,
                                digest=snap['digest'])
            self.db.execute('INSERT INTO native_page_receipts VALUES(?,?,?)',
                            (receipt_id, request, canonical(response)))
        return response

    def receipt(self, receipt_id):
        row = self.db.execute('SELECT response FROM native_page_receipts WHERE id=?', (receipt_id,)).fetchone()
        if not row:
            raise DiscoveryError('native receipt absent')
        return json.loads(row['response'])
