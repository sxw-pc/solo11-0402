"""CLI for cluster samples, client routes, and execution proof."""
import argparse,json,sqlite3
from .router import RouteBook

def apply(book,event):
    kind=event['kind'];p=event['data']
    if kind=='sample':
        book.sample(p['cluster'],p['revision'],p['collected_at'],p['resources'],p['complete'])
        return {'status':'sampled','cluster':p['cluster'],'revision':p['revision']}
    if kind=='route':
        return book.route(p['client'],p['request_id'],p['resource'],p['operation'],
                          p['acceptable_versions'],p['clusters'])
    if kind=='prove':
        return book.prove(p['receipt_id'],p['token'],p['server_revision'],p['business_allowed'],p['server_supported'])
    if kind=='prove-latest':
        prior=book.audit(p['client'],p['request_id'])['decision']
        return book.prove(p['receipt_id'],prior['token'],p['server_revision'],p['business_allowed'],p['server_supported'])
    if kind=='audit':return book.audit(p['client'],p['request_id'])
    if kind=='contract':
        book.register_contract(p['resource'],p['quorums'])
        return {'status':'registered','resource':p['resource'],'quorums':p['quorums']}
    if kind=='writer':
        book.register_writer(p['writer'],p['cluster'])
        return {'status':'registered','writer':p['writer'],'cluster':p['cluster']}
    if kind=='promise':
        return book.promise(p['issuer'],p['resource'],p['writer'],p['start_t'],p['end_t'])
    if kind=='promises':
        return book.promises(p.get('resource'),p.get('writer'))
    if kind=='clock':
        return {'now':book.advance_clock(p.get('steps',1)) if p.get('advance') else book.clock()}
    if kind=='windows':
        return book.authorization_windows(p['resources'],p.get('writer'),
                                          p.get('earliest',0),p.get('deadline',10))
    if kind=='negotiate-write':
        return book.negotiate_write(p['client'],p['request_id'],p['session_id'],p['resources'],
                                    p['operation'],p['acceptable_versions'],p['body'],
                                    p['earliest'],p['deadline'])
    if kind=='apply-write':
        return book.apply_write(p['client'],p['request_id'],p['write_id'],p['body'],
                                p['apply_time'],p['business_allowed'],
                                p.get('capability_supported',True))
    if kind=='write-audit':
        return book.write_audit(p.get('client'),p.get('request_id'))
    if kind=='event':
        return book.event(p['write_id'])
    raise ValueError('unsupported event kind: '+kind)

def run(path,scenario):
    db=sqlite3.connect(path);db.row_factory=sqlite3.Row
    book=RouteBook(db);trace=[]
    try:
        for event in scenario['events']:
            result=apply(book,event)
            trace.append({'kind':event['kind'],'result':result})
        return {'trace':trace,'outcome':trace[-1]['result'] if trace else {}}
    finally:db.close()

def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument('command',choices=['sample','route','prove','lease','demo'])
    p.add_argument('--db',default='api-route.sqlite');p.add_argument('--fixture',required=True)
    args=p.parse_args(argv)
    with open(args.fixture,encoding='utf8') as f:scenario=json.load(f)
    print(json.dumps(run(args.db,scenario),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
