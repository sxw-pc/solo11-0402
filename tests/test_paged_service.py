import sqlite3
import unittest
from api_route.discovery import DiscoveryError
from api_route.paged_service import PagedService


class PagedServiceTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.p = PagedService(self.db)
        self.rows = [dict(uid=u, value=u.upper()) for u in ('a','b','c')]
        self.p.snapshot('A',3,'pods','n',self.rows)
        self.p.open('ctx','alice','A',3,'pods','n','v1',2)

    def tearDown(self):
        self.db.close()

    def test_actual_pages_and_end(self):
        a=self.p.fetch('r1','alice','ctx')
        b=self.p.fetch('r2','alice','ctx',a['next'])
        self.assertEqual([x['uid'] for x in a['objects']+b['objects']], ['a','b','c'])
        self.assertIsNone(b['next'])
        self.assertEqual(self.p.manifest('A','pods','n',2)[0]['pages'],2)

    def test_expiry_preserves_real_first_page(self):
        a=self.p.fetch('r1','alice','ctx')
        self.p.floor('A',4)
        b=self.p.fetch('r2','alice','ctx',a['next'])
        self.assertEqual(b['status'],'expired')
        self.assertEqual(self.p.fetch('r1','alice','ctx'),a)
        self.assertEqual(self.p.receipt('r2')['cost'],1)

    def test_cannot_mix_context_cursor(self):
        a=self.p.fetch('r1','alice','ctx')
        self.p.open('other','alice','A',3,'pods','n','v1',2)
        with self.assertRaises(DiscoveryError):
            self.p.fetch('r2','alice','other',a['next'])

    def test_identity_and_client(self):
        a=self.p.fetch('r1','alice','ctx')
        with self.assertRaises(DiscoveryError):
            self.p.fetch('r1','alice','ctx',a['next'])
        with self.assertRaises(DiscoveryError):
            self.p.fetch('r2','bob','ctx')
        with self.assertRaises(DiscoveryError):
            self.p.open('ctx','alice','A',3,'pods','n','v2',2)

    def test_complete_pages_survive_later_expiry(self):
        a=self.p.fetch('r1','alice','ctx')
        b=self.p.fetch('r2','alice','ctx',a['next'])
        self.p.floor('A',4)
        self.assertEqual(self.p.receipt('r2'),b)
        self.assertEqual(self.p.fetch('r2','alice','ctx',a['next']),b)

    def test_empty_snapshot_still_needs_page(self):
        self.p.snapshot('B',1,'pods','n',[])
        self.p.open('empty','alice','B',1,'pods','n','v1',2)
        self.assertEqual(self.p.manifest('B','pods','n',2)[0]['pages'],1)
        r=self.p.fetch('e','alice','empty')
        self.assertEqual((r['status'],r['objects'],r['next']),('page',[],None))

    def test_snapshot_conflicts_and_floor(self):
        with self.assertRaises(DiscoveryError):
            self.p.snapshot('A',3,'pods','n',[dict(uid='x')])
        self.p.floor('A',3)
        with self.assertRaises(DiscoveryError):
            self.p.floor('A',2)
