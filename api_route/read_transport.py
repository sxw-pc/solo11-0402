"""Deterministic native read transport; no hedging policy or budget planner."""
import json
import sqlite3
from .discovery import DiscoveryError


class ReadTransport:
    def __init__(self, db: sqlite3.Connection):
        self.db=db
        db.executescript("""
        CREATE TABLE IF NOT EXISTS transport_clock(id INTEGER PRIMARY KEY, now_n INTEGER);
        INSERT OR IGNORE INTO transport_clock VALUES(1,0);
        CREATE TABLE IF NOT EXISTS transport_objects(cluster TEXT PRIMARY KEY, uid TEXT, payload TEXT);
        CREATE TABLE IF NOT EXISTS transport_channels(cluster TEXT PRIMARY KEY, delay INTEGER, broken INTEGER);
        CREATE TABLE IF NOT EXISTS transport_attempts(
          id TEXT PRIMARY KEY, request TEXT, cluster TEXT, resource TEXT, version TEXT,
          started INTEGER, ready INTEGER, status TEXT, receipt TEXT);
        """)

    def put(self,cluster,uid,payload):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO transport_objects VALUES(?,?,?)',
                            (cluster,uid,json.dumps(payload,sort_keys=True)))

    def channel(self,cluster,delay,broken=False):
        if delay<1: raise DiscoveryError('delay must be positive')
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO transport_channels VALUES(?,?,?)',
                            (cluster,delay,int(broken)))

    def now(self):
        return self.db.execute('SELECT now_n FROM transport_clock WHERE id=1').fetchone()[0]

    def start(self,attempt,cluster,resource,version):
        request=json.dumps([cluster,resource,version],separators=(',',':'))
        old=self.db.execute('SELECT * FROM transport_attempts WHERE id=?',(attempt,)).fetchone()
        if old:
            if old['request']!=request: raise DiscoveryError('attempt identity changed')
            return self.poll(attempt)
        ch=self.db.execute('SELECT * FROM transport_channels WHERE cluster=?',(cluster,)).fetchone()
        if not ch: raise DiscoveryError('channel absent')
        t=self.now()
        with self.db:
            self.db.execute('INSERT INTO transport_attempts VALUES(?,?,?,?,?,?,?,?,?)',
                            (attempt,request,cluster,resource,version,t,t+ch['delay'],'pending',None))
        return self.poll(attempt)

    def advance(self,t):
        if t<self.now(): raise DiscoveryError('clock cannot go backwards')
        # One-step clock prevents later object edits from being applied retroactively.
        if t>self.now()+1: raise DiscoveryError('advance by one tick')
        with self.db:
            self.db.execute('UPDATE transport_clock SET now_n=? WHERE id=1',(t,))
            rows=self.db.execute("SELECT * FROM transport_attempts WHERE status='pending' AND ready<=? ORDER BY id",(t,)).fetchall()
            for a in rows:
                ch=self.db.execute('SELECT * FROM transport_channels WHERE cluster=?',(a['cluster'],)).fetchone()
                sample=self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? ORDER BY revision DESC LIMIT 1',(a['cluster'],)).fetchone()
                obj=self.db.execute('SELECT * FROM transport_objects WHERE cluster=?',(a['cluster'],)).fetchone()
                supported=sample and 'get' in json.loads(sample['resources']).get(a['resource'],{}).get(a['version'],[])
                status='unavailable' if ch['broken'] else 'read' if obj and supported else 'unsupported'
                receipt=dict(attempt=a['id'],cluster=a['cluster'],resource=a['resource'],
                             version=a['version'],started=a['started'],completed=t,status=status,
                             revision=sample['revision'] if sample else None,
                             capability_digest=sample['digest'] if sample else None,
                             uid=obj['uid'] if status=='read' else None,
                             payload=json.loads(obj['payload']) if status=='read' else None,cost=1)
                self.db.execute('UPDATE transport_attempts SET status=?,receipt=? WHERE id=?',
                                (status,json.dumps(receipt,sort_keys=True),a['id']))

    def poll(self,attempt):
        a=self.db.execute('SELECT * FROM transport_attempts WHERE id=?',(attempt,)).fetchone()
        if not a: raise DiscoveryError('attempt absent')
        # No scheduled completion time, channel delay, or hidden world in public response.
        return json.loads(a['receipt']) if a['receipt'] else dict(attempt=attempt,status=a['status'],cost=1)

    def cancel(self,attempt):
        a=self.db.execute('SELECT * FROM transport_attempts WHERE id=?',(attempt,)).fetchone()
        if not a: raise DiscoveryError('attempt absent')
        if a['status']=='pending':
            with self.db:
                self.db.execute("UPDATE transport_attempts SET status='cancelled' WHERE id=?",(attempt,))
        return self.poll(attempt)
