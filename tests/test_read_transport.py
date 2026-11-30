import sqlite3
import unittest
from api_route.discovery import DiscoveryBook,DiscoveryError
from api_route.read_transport import ReadTransport


class ReadTransportTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.db.row_factory=sqlite3.Row
        self.d=DiscoveryBook(self.db)
        self.d.sample('a',1,0,{'pods':{'v1':['get']}},True)
        self.t=ReadTransport(self.db)
        self.t.put('a','uid',{'value':1})
        self.t.channel('a',2)

    def tearDown(self): self.db.close()

    def test_pending_does_not_leak_schedule(self):
        r=self.t.start('x','a','pods','v1')
        self.assertEqual(r,dict(attempt='x',status='pending',cost=1))
        self.t.advance(1)
        self.assertEqual(self.t.poll('x'),r)

    def test_actual_value_at_completion(self):
        self.t.start('x','a','pods','v1')
        self.t.advance(1)
        self.t.put('a','uid',{'value':2})
        self.t.advance(2)
        self.assertEqual(self.t.poll('x')['payload'],{'value':2})

    def test_withdraw_before_read(self):
        self.t.start('x','a','pods','v1')
        self.t.advance(1)
        self.d.sample('a',2,1,{},True)
        self.t.advance(2)
        self.assertEqual(self.t.poll('x')['status'],'unsupported')

    def test_completed_read_is_historical(self):
        self.t.start('x','a','pods','v1')
        self.t.advance(1)
        self.t.advance(2)
        old=self.t.poll('x')
        self.d.sample('a',2,3,{},True)
        self.t.put('a','uid',{'value':9})
        self.assertEqual(self.t.cancel('x'),old)
        self.assertEqual(self.t.start('x','a','pods','v1'),old)

    def test_cancel_before_read_preserves_cost(self):
        self.t.start('x','a','pods','v1')
        self.assertEqual(self.t.cancel('x')['status'],'cancelled')
        self.t.advance(1)
        self.t.advance(2)
        self.assertEqual(self.t.poll('x'),dict(attempt='x',status='cancelled',cost=1))

    def test_identity_immutable(self):
        self.t.start('x','a','pods','v1')
        with self.assertRaises(DiscoveryError):
            self.t.start('x','a','jobs','v1')

    def test_broken_channel_and_tick_order(self):
        self.t.channel('a',1,True)
        self.t.start('x','a','pods','v1')
        self.t.advance(1)
        self.assertEqual(self.t.poll('x')['status'],'unavailable')
        with self.assertRaises(DiscoveryError):self.t.advance(4)
