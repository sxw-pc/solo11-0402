import pathlib,sqlite3,tempfile,unittest,json
from api_route.router import RouteBook,DiscoveryError
from api_route.__main__ import run
import api_route

ROOT=pathlib.Path(__file__).resolve().parents[1]
print('IMPORTED_MODULE_FILE',api_route.__file__)

class RouteTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.db=sqlite3.connect(str(pathlib.Path(self.temp.name)/'route.sqlite'))
        self.addCleanup(self.db.close);self.db.row_factory=sqlite3.Row
        self.book=RouteBook(self.db)
    def sample(self,cluster,revision,resources,complete=True):
        self.book.sample(cluster,revision,revision*10,resources,complete)
    def route(self,request='r',operation='create',versions=None,clusters=None):
        return self.book.route('client',request,'widgets',operation,versions or ['v2','v1'],clusters or ['west','east'])
    def test_version_preference_over_cluster_priority(self):
        self.sample('west',1,{'widgets':{'v1':['get','create']}})
        self.sample('east',1,{'widgets':{'v2':['get','create']}})
        result=self.route();self.assertEqual((result['cluster'],result['version']),('east','v2'))
        self.assertEqual(len(self.book.audit('client','r')['candidates']),2)
    def test_partial_discovery_is_unknown_not_global_absence(self):
        self.sample('west',1,{},False);self.sample('east',1,{'widgets':{'v1':['get']}})
        self.assertEqual(self.route()['status'],'deferred')
    def test_complete_absence_is_unsupported(self):
        self.sample('west',1,{},True);self.sample('east',1,{},True)
        self.assertEqual(self.route()['status'],'unsupported')
    def test_read_only_does_not_supply_write_capability(self):
        self.sample('west',1,{'widgets':{'v2':['get','list']}})
        self.assertEqual(self.route(clusters=['west'])['status'],'unsupported')
        self.assertEqual(self.route(request='read',operation='get',clusters=['west'])['status'],'routed')
    def test_withdrawal_requires_reroute(self):
        self.sample('east',1,{'widgets':{'v2':['create']}})
        first=self.route(clusters=['east'])
        self.sample('east',2,{'widgets':{'v2':['get']}})
        receipt=self.book.prove('receipt',first['token'],2,True,False)
        self.assertEqual(receipt['outcome'],'reroute')
        self.assertEqual(self.book.audit('client','r')['decision']['revision'],1)
    def test_business_denial_differs_from_capability_failure(self):
        self.sample('east',1,{'widgets':{'v2':['create']}})
        first=self.route(clusters=['east'])
        self.assertEqual(self.book.prove('receipt',first['token'],1,False,True)['outcome'],'business-denied')
    def test_receipt_id_payload_is_immutable(self):
        self.sample('east',1,{'widgets':{'v2':['create']}})
        first=self.route(clusters=['east'])
        self.book.prove('receipt',first['token'],1,True,True)
        with self.assertRaises(DiscoveryError):self.book.prove('receipt',first['token'],1,False,True)
    def test_same_revision_conflict_and_request_reuse(self):
        self.sample('east',1,{'widgets':{'v2':['create']}})
        with self.assertRaises(DiscoveryError):self.sample('east',1,{'widgets':{'v2':['delete']}})
        self.route(clusters=['east'])
        with self.assertRaises(DiscoveryError):self.route(operation='delete',clusters=['east'])
    def test_fixtures_change_observable_result(self):
        normal=json.loads((ROOT/'examples/proof-normal.json').read_text(encoding='utf8'))
        failure=json.loads((ROOT/'examples/proof-withdrawn.json').read_text(encoding='utf8'))
        good=run(str(pathlib.Path(self.temp.name)/'good.sqlite'),normal)
        bad=run(str(pathlib.Path(self.temp.name)/'bad.sqlite'),failure)
        self.assertEqual(good['outcome']['outcome'],'accepted')
        self.assertEqual(bad['outcome']['outcome'],'reroute')
    def test_withdrawal_retries_on_other_cluster_with_new_request(self):
        self.sample('east',1,{'widgets':{'v2':['create']}})
        self.sample('west',1,{'widgets':{'v2':['create']}})
        original=self.route(clusters=['east','west'])
        self.assertEqual(original['cluster'],'east')
        self.sample('east',2,{'widgets':{'v2':['get']}})
        self.assertEqual(self.book.prove('receipt',original['token'],2,True,False)['outcome'],'reroute')
        replacement=self.route(request='r2',clusters=['east','west'])
        self.assertEqual(replacement['cluster'],'west')
        self.assertEqual(self.book.prove('receipt2',replacement['token'],1,True,True)['outcome'],'accepted')

if __name__=='__main__':unittest.main()
