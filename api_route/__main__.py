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
    p=argparse.ArgumentParser();p.add_argument('command',choices=['sample','route','prove','demo'])
    p.add_argument('--db',default='api-route.sqlite');p.add_argument('--fixture',required=True)
    args=p.parse_args(argv)
    with open(args.fixture,encoding='utf8') as f:scenario=json.load(f)
    print(json.dumps(run(args.db,scenario),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
