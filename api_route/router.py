"""Cross-cluster API operation routing backed by discovery evidence."""
import hashlib,json,sqlite3
from .discovery import DiscoveryBook,DiscoveryError
from .paged_service import PagedService

class RouteBook:
    def __init__(self,db:sqlite3.Connection):
        self.db=db;self.discovery=DiscoveryBook(db);self.paged=PagedService(db)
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

    # ---- federated budgeted resource listings ---- #

    def sample_list(self, cluster, revision, resource, namespace, version,
                    page_size, objects):
        """Publish a native snapshot and its manifest for list negotiation.

        The native page producer owns the immutable revision and real pages;
        this wrapper only records the manifest digest so that negotiation can
        bind a candidate cut without fetching objects.
        """
        digest=self.paged.snapshot(cluster,revision,resource,namespace,objects)
        pages=self.paged.manifest(cluster,resource,namespace,page_size)
        entry=next(p for p in pages if p['rv']==revision)
        self.discovery.record_list_manifest(
            cluster,revision,resource,namespace,version,page_size,
            entry['count'],entry['pages'],entry['digest'])
        return digest

    def declare_migration(self,migration_id,uid,from_cluster,delete_rv,to_cluster,add_rv):
        self.discovery.declare_migration(migration_id,uid,from_cluster,delete_rv,to_cluster,add_rv)

    def list_route(self,client,request_id,resource,namespace,version,clusters,budget,page_size):
        clusters=list(clusters)
        return self.discovery.negotiate_list(client,request_id,resource,namespace,version,
                                             clusters,budget,page_size)

    def list_audit(self,client,request_id):
        row=self.db.execute('SELECT * FROM federated_lists WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        if not row:raise DiscoveryError('federated list absent')
        return self.discovery._list_public(row)

    def start_list_attempt(self,client,request_id,attempt_id,cut=None):
        """Begin a new attempt for this logical query.

        A fresh attempt spends the query's already-charged budget; there is no
        per-attempt reset.  An explicit cut lets the caller pick another
        maximal legal cut (e.g. favoring the other cluster) without touching
        any earlier attempt's pages.
        """
        row=self.db.execute('SELECT * FROM federated_lists WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        if not row:raise DiscoveryError('federated list absent')
        existing=self.db.execute('SELECT * FROM federated_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()
        if existing:
            if existing['token']!=row['token']:raise DiscoveryError('attempt belongs to another list query')
            return self.discovery._list_public(row)
        candidates=json.loads(row['candidates'])
        chosen_cut=self.discovery._choose_cut(candidates,cut)
        if chosen_cut is None:
            raise DiscoveryError('no legal cut within the page budget')
        prep=self._prepare_attempt(row,chosen_cut,candidates)
        with self.db:
            self.db.execute('INSERT INTO federated_attempts VALUES(?,?,?,?,?)',
                            (attempt_id,row['token'],json.dumps(chosen_cut,sort_keys=True),'fetching',None))
            self.db.execute('UPDATE federated_lists SET cut=?,manifests=?,migrations=?,plan=?,candidates=? WHERE token=?',
                            (json.dumps(chosen_cut,sort_keys=True),json.dumps(prep['manifests'],sort_keys=True),
                             json.dumps(prep['migrations'],sort_keys=True),json.dumps(prep['plan'],sort_keys=True),
                             json.dumps(prep['candidates'],sort_keys=True),row['token']))
        return self.discovery._list_public(self.db.execute('SELECT * FROM federated_lists WHERE token=?',(row['token'],)).fetchone())

    def _prepare_attempt(self,row,cut,candidates):
        entry=next(c for c in candidates if c['cut']==cut)
        return {'manifests':entry['manifests'],'migrations':entry['migrations'],
                'plan':entry['plan'],'candidates':candidates}

    def list_fetch(self,client,request_id,attempt_id,page_receipt_id,cluster,cursor=None):
        """Fetch one native page and settle its budget charge.

        Completion and objects are decided solely by receipts stored in
        native_page_receipts; caller-supplied objects/complete are ignored.
        """
        row=self.db.execute('SELECT * FROM federated_lists WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        if not row:raise DiscoveryError('federated list absent')
        attempt=self.db.execute('SELECT * FROM federated_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()
        if not attempt or attempt['token']!=row['token']:
            raise DiscoveryError('attempt does not belong to this list query')
        if attempt['state']=='complete':raise DiscoveryError('attempt already complete')
        cut=json.loads(attempt['cut'])
        if cluster not in cut:raise DiscoveryError('cluster is not part of the selected cut')
        rv=cut[cluster]
        context=self._native_context(client,row,cluster,rv)
        already=self.db.execute('SELECT 1 FROM native_page_receipts WHERE id=?',(page_receipt_id,)).fetchone()
        if not already and not self.discovery.has_page_budget(row['token']):
            # Refuse before the native fetch; an unaffordable page must not
            # exist as an uncharged receipt.
            raise DiscoveryError('federated page budget exhausted')
        response=self.paged.fetch(page_receipt_id,client,context,cursor)
        self._validate_page(response,client,context,cluster,rv,row)
        self.discovery.charge_page(row['token'],page_receipt_id)
        if not self.db.execute('SELECT 1 FROM federated_pages WHERE attempt_id=? AND receipt_id=?',
                               (attempt_id,page_receipt_id)).fetchone():
            self.discovery.append_page(row['token'],attempt_id,cluster,response,page_receipt_id)
        return self._settle(client,request_id,attempt_id)

    def _native_context(self,client,row,cluster,rv):
        raw=f'fedlist:{row["token"]}:{cluster}:{rv}'
        context='ctx-'+hashlib.sha256(raw.encode()).hexdigest()[:24]
        return self.paged.open(context,client,cluster,rv,row['resource'],row['namespace'],
                               row['version'],row['page_size'])

    def _validate_page(self,response,client,context,cluster,rv,row):
        if response.get('context')!=context or response.get('client')!=client:
            raise DiscoveryError('native page receipt belongs to another context')
        if response.get('cluster')!=cluster or response.get('rv')!=rv:
            raise DiscoveryError('native page receipt belongs to another cut')
        if (response.get('resource'),response.get('namespace'),response.get('version'))!=(
                row['resource'],row['namespace'],row['version']):
            raise DiscoveryError('native page receipt belongs to another list scope')

    def _settle(self,client,request_id,attempt_id):
        row=self.db.execute('SELECT * FROM federated_lists WHERE client=? AND request_id=?',(client,request_id)).fetchone()
        pages=self.discovery.attempt_pages(attempt_id)
        cut=json.loads(self.db.execute('SELECT cut FROM federated_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()['cut'])
        clusters=json.loads(row['clusters'])
        migs=self.discovery.migrations_for_cut(cut)
        result=self._evaluate_list(row,cut,clusters,migs,pages)
        return self.discovery.finalize_attempt(row['token'],attempt_id,result)

    def _evaluate_list(self,row,cut,clusters,migs,pages):
        by_cluster={c:[] for c in clusters}
        for entry in pages:by_cluster.setdefault(entry['cluster'],[]).append(entry)
        objects_by_cluster={};complete=True;problems=[]
        for cluster in clusters:
            seq=by_cluster.get(cluster,[])
            objects,ok,why=self._verify_chain(cluster,cut[cluster],seq)
            objects_by_cluster[cluster]=objects
            if not ok:
                complete=False;problems.append(f'{cluster}: {why}')
        if complete:
            objects,why=self._merge(clusters,objects_by_cluster,migs)
            if why:
                complete=False;problems.append(why)
        else:
            # Preserve what was actually seen for the operator, even though it
            # is not a deliverable list.
            objects={}
            for cluster in clusters:
                objects.update(objects_by_cluster.get(cluster,{}))
        return {'complete':complete,'cut':cut,'clusters':clusters,
                'objects':sorted(objects.items()) if complete else [],
                'seen_objects':sorted(objects.items()),
                'revision_count':len(cut),'problems':problems,
                'charged_pages':self.db.execute('SELECT COUNT(*) FROM federated_charges WHERE token=?',
                                                (row['token'],)).fetchone()[0]}

    def _verify_chain(self,cluster,rv,entries):
        if not entries:return {},False,'no page receipt'
        seen_receipts=set()
        for entry in entries:
            if entry.get('receipt_id') in seen_receipts:
                return {},False,'same native receipt recorded twice'
            seen_receipts.add(entry.get('receipt_id'))
        seq=[entry['page'] for entry in entries]
        cursor=None;seen=set();objects={};end_seen=False
        for page in seq:
            if page.get('context')!=seq[0].get('context'):return objects,False,'pages span different contexts'
            if page.get('cluster')!=cluster or page.get('rv')!=rv:return objects,False,'page belongs to another cut'
            if page.get('cursor')!=cursor:return objects,False,'page chain is not contiguous'
            if cursor is not None and cursor in seen:return objects,False,'cursor repeated in chain'
            seen.add(cursor)
            if end_seen:
                return objects,False,'pages follow a terminal page'
            if page.get('status')!='page':
                end_seen=True
                continue
            for obj in page.get('objects',[]):
                uid=obj.get('uid')
                if uid in objects:return objects,False,'duplicate UID across pages'
                objects[uid]=dict(obj)
            if page.get('next') is None:
                end_seen=True
            else:
                cursor=page.get('next')
        if not end_seen:return objects,False,'page chain has no terminal page'
        terminal=seq[-1]
        if terminal.get('status')!='page':return objects,False,f'terminal response is {terminal.get("status")}'
        if terminal.get('next') is not None:return objects,False,'terminal page still advertises a continuation'
        return objects,True,''

    def _merge(self,clusters,objects_by_cluster,migs):
        live={c:dict(objects_by_cluster.get(c,{})) for c in clusters}
        for m in migs:
            src,dst=m['from_cluster'],m['to_cluster']
            if m['uid'] in live[src] and m['uid'] in live[dst]:
                return {},f'migration {m["id"]} would duplicate {m["uid"]}'
            if m['uid'] in live[src]:
                # Deleted from the source cluster; the target snapshot (whose
                # revision already includes the add) supplies the live object.
                live[src].pop(m['uid'])
        merged={}
        for cluster in clusters:
            for uid,obj in live[cluster].items():
                if uid in merged:return {},f'UID {uid} appears in several clusters'
                merged[uid]=obj
        return merged,''
