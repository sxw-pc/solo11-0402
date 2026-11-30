"""Cross-cluster API operation routing backed by discovery evidence."""
import hashlib,json,sqlite3
from .discovery import DiscoveryBook,DiscoveryError

class RouteBook:
    def __init__(self,db:sqlite3.Connection):
        self.db=db;self.discovery=DiscoveryBook(db)
        db.executescript('''
        CREATE TABLE IF NOT EXISTS route_requests (
          client TEXT NOT NULL, request_id TEXT NOT NULL, resource TEXT NOT NULL,
          operation TEXT NOT NULL, acceptable_versions TEXT NOT NULL, clusters TEXT NOT NULL,
          PRIMARY KEY(client,request_id));
        CREATE TABLE IF NOT EXISTS route_candidates (
          client TEXT NOT NULL, request_id TEXT NOT NULL, cluster TEXT NOT NULL,
          revision INTEGER, version TEXT, status TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(client,request_id,cluster));
        CREATE TABLE IF NOT EXISTS route_decisions (
          token TEXT PRIMARY KEY, client TEXT NOT NULL, request_id TEXT NOT NULL,
          cluster TEXT, revision INTEGER, version TEXT, status TEXT NOT NULL,
          reason TEXT NOT NULL, UNIQUE(client,request_id));
        CREATE TABLE IF NOT EXISTS route_receipts (
          id TEXT PRIMARY KEY, token TEXT NOT NULL, server_revision INTEGER NOT NULL,
          business_allowed INTEGER NOT NULL, server_supported INTEGER NOT NULL,
          outcome TEXT NOT NULL, reason TEXT NOT NULL);
        ''')

    def sample(self,cluster,revision,at,resources,complete):
        self.discovery.sample(cluster,revision,at,resources,complete)

    def _candidates(self,clusters,resource,operation,versions):
        candidates=[]
        for priority,cluster in enumerate(clusters):
            sample=self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? ORDER BY revision DESC LIMIT 1',(cluster,)).fetchone()
            if not sample:
                candidates.append({'cluster':cluster,'revision':None,'version':None,'status':'unknown','reason':'no discovery sample','rank':None});continue
            resources=json.loads(sample['resources']);variants=resources.get(resource,{})
            chosen=next((version for version in versions if operation in variants.get(version,[])),None)
            if chosen:
                candidates.append({'cluster':cluster,'revision':sample['revision'],'version':chosen,'status':'supported','reason':'operation advertised by this cluster','rank':(versions.index(chosen),priority)})
            elif not sample['complete']:
                candidates.append({'cluster':cluster,'revision':sample['revision'],'version':None,'status':'unknown','reason':'partial discovery cannot prove absence','rank':None})
            else:
                candidates.append({'cluster':cluster,'revision':sample['revision'],'version':None,'status':'unsupported','reason':'resource, version, or operation absent','rank':None})
        return candidates

    def route(self,client,request_id,resource,operation,versions,clusters):
        if not clusters or len(clusters)!=len(set(clusters)) or not versions or len(versions)!=len(set(versions)):
            raise DiscoveryError('route requires ordered unique clusters and versions')
        old=self.db.execute('SELECT * FROM route_requests WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        payload=(resource,operation,json.dumps(versions),json.dumps(clusters))
        if old:
            if (old['resource'],old['operation'],old['acceptable_versions'],old['clusters'])!=payload:
                raise DiscoveryError('request ID reused with changed route requirement')
            return self.audit(client,request_id)['decision']
        candidates=self._candidates(clusters,resource,operation,versions)
        supported=[c for c in candidates if c['status']=='supported']
        if supported:
            chosen=min(supported,key=lambda c:c['rank']);status='routed';reason='best compatible version and authorized cluster priority'
        elif any(c['status']=='unknown' for c in candidates):
            chosen=None;status='deferred';reason='at least one candidate has incomplete discovery'
        else:chosen=None;status='unsupported';reason='all complete candidates lack operation'
        cluster=chosen['cluster'] if chosen else None
        revision=chosen['revision'] if chosen else None
        version=chosen['version'] if chosen else None
        token=hashlib.sha256(json.dumps([client,request_id,resource,operation,versions,clusters,cluster,revision,version],sort_keys=True).encode()).hexdigest()[:32]
        with self.db:
            self.db.execute('INSERT INTO route_requests VALUES(?,?,?,?,?,?)',(client,request_id,*payload))
            for c in candidates:
                self.db.execute('INSERT INTO route_candidates VALUES(?,?,?,?,?,?,?)',
                                (client,request_id,c['cluster'],c['revision'],c['version'],c['status'],c['reason']))
            self.db.execute('INSERT INTO route_decisions VALUES(?,?,?,?,?,?,?,?)',
                            (token,client,request_id,cluster,revision,version,status,reason))
        return {'token':token,'client':client,'request_id':request_id,'cluster':cluster,
                'revision':revision,'version':version,'status':status,'reason':reason}

    def prove(self,receipt_id,token,server_revision,business_allowed,server_supported):
        decision=self.db.execute('SELECT * FROM route_decisions WHERE token=?',(token,)).fetchone()
        if not decision:raise DiscoveryError('unknown route token')
        prior=self.db.execute('SELECT * FROM route_receipts WHERE id=?',(receipt_id,)).fetchone()
        if prior:
            if (prior['token'],prior['server_revision'],prior['business_allowed'],prior['server_supported'])!=(token,server_revision,int(business_allowed),int(server_supported)):
                raise DiscoveryError('receipt ID reused with changed execution evidence')
            return dict(prior)
        if decision['status']=='deferred':outcome,reason='deferred','discovery incomplete; cannot execute'
        elif decision['status']!='routed':outcome,reason='unsupported','no compatible cluster was selected'
        else:
            latest=self.db.execute('SELECT * FROM discovery_responses WHERE cluster=? ORDER BY revision DESC LIMIT 1',(decision['cluster'],)).fetchone()
            requirement=self.db.execute('SELECT * FROM route_requests WHERE client=? AND request_id=?',(decision['client'],decision['request_id'])).fetchone()
            variants=json.loads(latest['resources']).get(requirement['resource'],{}) if latest else {}
            actual=latest and requirement['operation'] in variants.get(decision['version'],[])
            if not latest or server_revision!=latest['revision']:
                outcome,reason='reroute','server revision differs from current discovery'
            elif not actual or not server_supported:
                outcome,reason='reroute','selected cluster withdrew negotiated capability'
            elif not business_allowed:
                outcome,reason='business-denied','API capability exists but operation was not authorized'
            else:outcome,reason='accepted','cluster capability and business authorization both hold'
        with self.db:
            self.db.execute('INSERT INTO route_receipts VALUES(?,?,?,?,?,?,?)',
                            (receipt_id,token,server_revision,int(business_allowed),int(server_supported),outcome,reason))
        return dict(self.db.execute('SELECT * FROM route_receipts WHERE id=?',(receipt_id,)).fetchone())

    def audit(self,client,request_id):
        decision=self.db.execute('SELECT * FROM route_decisions WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        if not decision:raise DiscoveryError('route decision missing')
        candidates=[dict(x) for x in self.db.execute('SELECT * FROM route_candidates WHERE client=? AND request_id=? ORDER BY cluster',(client,request_id))]
        receipts=[dict(x) for x in self.db.execute('SELECT * FROM route_receipts WHERE token=? ORDER BY id',(decision['token'],))]
        return {'decision':dict(decision),'candidates':candidates,'receipts':receipts}
