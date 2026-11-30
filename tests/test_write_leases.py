"""Finite-lease primary-writer routing tests.

Every scenario drives the public RouteBook / DiscoveryBook surface: contracts
and promises are formed through it, windows are queried from it, and writes are
only observable through the simulated event table rows.
"""
import json
import pathlib
import sqlite3
import tempfile
import unittest

from api_route.router import RouteBook, DiscoveryError
from api_route.write_leases import WriteLeaseBook, LeaseError, MAX_CLOCK

# Four issuers, three allowed quorums, two resources, two writers, clock 0..10.
ISSUERS = ('A', 'B', 'C', 'D')
R_QUORUMS = (('A', 'B'), ('B', 'C'))
S_QUORUMS = (('A', 'B'), ('B', 'C'), ('B', 'D'))
BODY = {'event': 'widget-rotate', 'payload': {'angle': 180}}


class WriteLeaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db_path = str(pathlib.Path(self.temp.name) / 'leases.sqlite')
        self.db = sqlite3.connect(self.db_path)
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.book = RouteBook(self.db)
        self.book.register_contract('r', R_QUORUMS)
        self.book.register_contract('s', S_QUORUMS)
        self.book.register_writer('jia', 'cluster-jia')
        self.book.register_writer('yi', 'cluster-yi')

    # -------------------------------------------------------------- fixtures
    def discovery(self, revision=1, create=True, complete=True):
        resources = {'r': {'v2': (['get', 'create'] if create else ['get'])},
                     's': {'v2': (['get', 'create'] if create else ['get'])}}
        self.book.sample('core', revision, revision * 10, resources, complete)

    def session(self, session_id='sess-1', client='client', revision=1):
        self.book.discovery.session(session_id, 'core', client, revision)

    def negotiate(self, client='client', request_id='w-1', session_id='sess-1',
                  resources=('r', 's'), earliest=0, deadline=10, body=BODY):
        return self.book.negotiate_write(client, request_id, session_id, list(resources),
                                         'create', ['v2'], body, earliest, deadline)

    def windows(self, resources=('r', 's'), earliest=0, deadline=10):
        rows = self.book.authorization_windows(list(resources),
                                               earliest=earliest, deadline=deadline)
        return {(w['writer'], w['start'], w['end']): w for w in rows}

    def boundary_promises(self):
        # jia: A covers [0,5), B covers [1,7) -> certificate only on [1,5).
        self.book.promise('A', 'r', 'jia', 0, 5)
        self.book.promise('B', 'r', 'jia', 1, 7)
        # yi: C [6,9), B [7,10) -> effective only on [7,9).
        self.book.promise('B', 'r', 'yi', 7, 10)
        self.book.promise('C', 'r', 'yi', 6, 9)

    def boundary_promises_both_resources(self):
        # Each resource earns its own tickets; r and s cannot pool promises.
        self.boundary_promises()
        for resource in ('s',):
            self.book.promise('A', resource, 'jia', 0, 5)
            self.book.promise('B', resource, 'jia', 1, 7)
            self.book.promise('B', resource, 'yi', 7, 10)
            self.book.promise('C', resource, 'yi', 6, 9)

    # ------------------------------------------------------------- scenarios
    def test_boundary_gap_is_not_stitched_from_ticket_expiries(self):
        self.boundary_promises()
        intervals = self.book.resource_intervals('r')
        self.assertEqual([(w['start'], w['end']) for w in intervals['jia']], [(1, 5)])
        self.assertEqual([(w['start'], w['end']) for w in intervals['yi']], [(7, 9)])
        # The 5..7 hole is a hole: no writer, no max-expiry stitching, and an
        # earlier B ticket for jia cannot be pushed to 7.
        joint = self.windows(resources=('r',), earliest=2, deadline=9)
        self.assertEqual(sorted((k[1], k[2]) for k in joint), [(2, 5), (7, 9)])
        for t in (5, 6):
            self.assertEqual(
                self.book.leases.available_windows(['r'], earliest=t, deadline=t + 1), [])
        # The unclipped query still reports the full [1,5) and [7,9) windows.
        full = self.windows(resources=('r',), earliest=0, deadline=10)
        self.assertEqual(sorted((k[1], k[2]) for k in full), [(1, 5), (7, 9)])
        # Witnesses are segmented and point at the real promise records.
        jia_window = joint[('jia', 2, 5)]
        segment = jia_window['segments'][0]
        self.assertEqual(segment['start'], 2)
        witness = segment['witnesses']['r'][0]
        self.assertEqual(witness['quorum'], ['A', 'B'])
        self.assertEqual(sorted(p['issuer'] for p in witness['promises']), ['A', 'B'])
        self.assertTrue(all(p['promise_id'].startswith('p-') for p in witness['promises']))
        yi_window = joint[('yi', 7, 9)]
        self.assertEqual(yi_window['segments'][0]['witnesses']['r'][0]['quorum'], ['B', 'C'])

    def test_quorum_switch_keeps_one_continuous_interval_with_switch_witness(self):
        # r: jia writes 0..6 continuously but must switch quorum at t=3.
        self.book.promise('A', 'r', 'jia', 0, 3)
        self.book.promise('B', 'r', 'jia', 0, 6)
        self.book.promise('C', 'r', 'jia', 3, 6)
        intervals = self.book.resource_intervals('r', writer='jia')['jia']
        self.assertEqual([(w['start'], w['end']) for w in intervals], [(0, 6)])
        only = intervals[0]
        self.assertEqual([(seg['start'], seg['end']) for seg in only['segments']],
                         [(0, 3), (3, 6)])
        self.assertEqual(only['segments'][0]['witnesses']['r'][0]['quorum'], ['A', 'B'])
        self.assertEqual(only['segments'][1]['witnesses']['r'][0]['quorum'], ['B', 'C'])
        # s authorizes jia only on [2,4): the joint write cannot split.
        self.book.promise('A', 's', 'jia', 2, 4)
        self.book.promise('B', 's', 'jia', 2, 4)
        joint = self.windows(resources=('r', 's'))
        self.assertEqual(sorted((k[1], k[2]) for k in joint), [(2, 4)])
        joint_window = joint[('jia', 2, 4)]
        self.assertEqual(set(joint_window['segments'][0]['witnesses']), {'r', 's'})

    def test_partition_choice_jia_now_or_yi_later_on_identical_input(self):
        self.boundary_promises_both_resources()
        self.discovery()
        self.session()
        result = self.negotiate(earliest=2, deadline=9)
        self.assertEqual(result['status'], 'ready')
        joint = self.windows(earliest=2, deadline=9)
        self.assertEqual(sorted((k[0], k[1], k[2]) for k in joint),
                         [('jia', 2, 5), ('yi', 7, 9)])
        # Choice 1: honor jia's still-valid old promise at t=2 in the partition.
        self.assertEqual(self.book.clock(), 0)
        self.book.advance_clock(2)
        receipt = self.book.apply_write('client', 'w-1', 'evt-1', BODY, 2,
                                        business_allowed=True)
        self.assertEqual((receipt['outcome'], receipt['writer'], receipt['cluster'],
                          receipt['applied_at']),
                         ('applied', 'jia', 'cluster-jia', 2))
        self.assertEqual(receipt['resources'], ['r', 's'])
        self.assertEqual(len(self.book.events()), 1)
        # Choice 2, same promise set and request shape: wait for yi at t=7.
        self.session(session_id='sess-2', client='client2')
        self.negotiate(client='client2', request_id='w-2', session_id='sess-2',
                       earliest=2, deadline=9)
        self.book.advance_clock(5)
        self.assertEqual(self.book.clock(), 7)
        later = self.book.apply_write('client2', 'w-2', 'evt-2', BODY, 7,
                                      business_allowed=True)
        self.assertEqual((later['outcome'], later['writer'], later['cluster'],
                          later['applied_at']),
                         ('applied', 'yi', 'cluster-yi', 7))
        self.assertEqual(len(self.book.events()), 2)

    def test_late_receipt_survives_and_expired_cert_cannot_write_again(self):
        self.boundary_promises_both_resources()
        self.discovery()
        self.session()
        self.negotiate(earliest=2, deadline=9)
        self.book.advance_clock(4)
        first = self.book.apply_write('client', 'w-1', 'evt-1', BODY, 4,
                                      business_allowed=True)
        self.assertEqual(first['applied_at'], 4)
        # Time passes; yi legally takes over at 7. jia's old event must remain
        # a legally completed-at-4 event rather than being erased.
        self.book.advance_clock(3)
        self.assertEqual(self.book.clock(), 7)
        queried = self.book.event('evt-1')
        self.assertEqual((queried['writer'], queried['applied_at']), ('jia', 4))
        # Re-sending the same logical write identity with its original binding
        # replays the original effect; nothing is appended to yi. The late
        # receipt carries the real application time (4), not the current clock.
        replay = self.book.apply_write('client', 'w-1', 'evt-1', BODY, 4,
                                       business_allowed=True)
        self.assertEqual(replay['outcome'], 'replayed')
        self.assertEqual((replay['writer'], replay['applied_at']), ('jia', 4))
        self.assertEqual(len(self.book.events()), 1)
        # The same identity presented as a *new* t=7 write is a binding change.
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-1', 'evt-1', BODY, 7,
                                  business_allowed=True)
        # Identity reuse with changed body is rejected before any event append.
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-1', 'evt-1', {'event': 'tampered'}, 4,
                                  business_allowed=True)
        # The same binding at the apply-time layer is likewise immutable.
        with self.assertRaises(LeaseError):
            self.book.leases.apply_write('evt-1', 'jia', ['r', 's'],
                                         self.book.leases.event('evt-1')['body_digest'],
                                         7, 'tok', True, True)
        # A brand-new write under jia's now-expired certificate is refused on the
        # live promise check and appends nothing (no new event for jia). yi at t=7
        # is legal, so explicitly claiming jia's writer is what must be rejected.
        with self.assertRaises(LeaseError):
            self.book.leases.apply_write(
                'evt-jia', 'jia', ['r', 's'],
                self.book.discovery.write_negotiation('client', 'w-1')['body_digest'],
                7, 'tok', business_allowed=True, capability_supported=True)
        self.assertIsNone(self.book.event('evt-jia'))
        # A distinct write identity is judged at its own real apply time: yi is legal.
        self.negotiate(client='client', request_id='w-9', earliest=7, deadline=9)
        second = self.book.apply_write('client', 'w-9', 'evt-9', BODY, 7,
                                       business_allowed=True)
        self.assertEqual((second['writer'], second['applied_at']), ('yi', 7))
        self.assertEqual(len(self.book.events()), 2)

    def test_multi_resource_write_is_all_or_nothing(self):
        # r supports jia 0..6 with a quorum switch at 3; s only on [2,4).
        self.book.promise('A', 'r', 'jia', 0, 3)
        self.book.promise('B', 'r', 'jia', 0, 6)
        self.book.promise('C', 'r', 'jia', 3, 6)
        self.book.promise('A', 's', 'jia', 2, 4)
        self.book.promise('B', 's', 'jia', 2, 4)
        self.discovery()
        self.session()
        self.negotiate(earliest=2, deadline=6)
        self.book.advance_clock(3)
        receipt = self.book.apply_write('client', 'w-1', 'evt-1', BODY, 3,
                                        business_allowed=True)
        self.assertEqual((receipt['writer'], receipt['applied_at']), ('jia', 3))
        # At t=4 s has expired: the brand-new group write fails as a whole -
        # it must not write r first and then fail s.
        self.book.advance_clock(1)
        before = len(self.book.events())
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-2', 'evt-2', BODY, 4,
                                  business_allowed=True)
        self.assertEqual(len(self.book.events()), before)
        # The earlier successful receipt is still queryable.
        self.assertEqual(self.book.event('evt-1')['applied_at'], 3)

    def test_overlapping_issuance_conflict_is_rejected_without_half_update(self):
        self.book.promise('A', 'r', 'jia', 1, 5)
        before = len(self.book.promises())
        # A cannot promise the same resource to another writer over an overlap.
        with self.assertRaises(DiscoveryError):
            self.book.promise('A', 'r', 'yi', 4, 8)
        self.assertEqual(len(self.book.promises()), before)
        # Touching half-open windows do not overlap: [1,5) then [5,8) is fine.
        self.book.promise('A', 'r', 'yi', 5, 8)
        # The rejected conflict changed nothing: jia's interval still starts at 1.
        self.book.promise('B', 'r', 'jia', 1, 5)
        self.assertEqual(
            [(w['start'], w['end']) for w in self.book.resource_intervals('r', 'jia')['jia']],
            [(1, 5)])
        # Same-issuer overlap for the SAME writer is allowed and merges coverage.
        self.book.promise('A', 'r', 'jia', 0, 3)
        self.book.promise('B', 'r', 'jia', 0, 6)
        self.book.promise('C', 'r', 'jia', 3, 6)
        self.assertEqual(
            [(w['start'], w['end']) for w in self.book.resource_intervals('r', 'jia')['jia']],
            [(0, 6)])
        after_merge = len(self.book.promises())
        # A duplicate promise is idempotent.
        self.book.promise('A', 'r', 'jia', 0, 3)
        self.assertEqual(len(self.book.promises()), after_merge)
        # One revocation announcement cannot cancel an exclusive commitment.
        with self.assertRaises(LeaseError):
            self.book.leases.announce_revocation('A', 'r', 'jia', 1, 5)
        self.assertEqual(len(self.book.promises()), after_merge)

    def test_promises_and_events_survive_restart(self):
        self.boundary_promises_both_resources()
        self.discovery()
        self.session()
        self.negotiate(earliest=2, deadline=9)
        self.book.advance_clock(2)
        self.book.apply_write('client', 'w-1', 'evt-1', BODY, 2, business_allowed=True)
        self.db.close()
        reopened = sqlite3.connect(self.db_path)
        reopened.row_factory = sqlite3.Row
        restarted = RouteBook(reopened)
        try:
            self.assertEqual(restarted.clock(), 2)
            self.assertEqual(len(restarted.promises()), 8)
            self.assertEqual(restarted.event('evt-1')['writer'], 'jia')
            joint = restarted.authorization_windows(['r'], earliest=2, deadline=9)
            self.assertEqual(sorted((w['writer'], w['start'], w['end']) for w in joint),
                             [('jia', 2, 5), ('yi', 7, 9)])
        finally:
            reopened.close()

    def test_missing_promise_is_pending_lease_not_unsupported(self):
        # No promises at all; discovery advertises the operation. Missing
        # commitments are only temporarily unauthorizable.
        self.discovery()
        self.session(session_id='sess-p', client='p')
        result = self.book.negotiate_write('p', 'w-p', 'sess-p', ['r'], 'create',
                                           ['v2'], BODY, 0, 10)
        self.assertEqual(result['status'], 'pending-lease')
        self.assertIn('no current promise', result['reason'])
        self.assertEqual(self.book.authorization_windows(['r']), [])
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('p', 'w-p', 'evt-p', BODY, 0, business_allowed=True)
        self.assertIsNone(self.book.event('evt-p'))

    def test_discovery_unsupported_is_distinct_from_missing_lease(self):
        self.discovery(revision=1)
        self.discovery(revision=2, create=False)
        self.book.discovery.session('sess-2', 'core', 'client', 2)
        result = self.book.negotiate_write('client', 'w-x', 'sess-2', ['r'], 'create',
                                           ['v2'], BODY, 0, 10)
        self.assertEqual(result['status'], 'unsupported')
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-x', 'evt-x', BODY, 2,
                                  business_allowed=True)
        self.assertIsNone(self.book.event('evt-x'))

    def test_stale_discovery_and_denials_block_apply_without_appending(self):
        self.boundary_promises_both_resources()
        self.discovery(revision=1)
        self.discovery(revision=2)  # still supports create, but revision moved
        self.session(session_id='sess-1', revision=1)
        self.negotiate(earliest=2, deadline=9)
        self.book.advance_clock(2)
        # The old frozen revision is no longer current: cached negotiation
        # cannot execute out of bounds.
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-1', 'evt-1', BODY, 2,
                                  business_allowed=True)
        self.book.discovery.session('sess-2', 'core', 'client', 2)
        self.negotiate(client='client', request_id='w-2', session_id='sess-2',
                       earliest=2, deadline=9)
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-2', 'evt-2', BODY, 2,
                                  business_allowed=False)
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-2', 'evt-2', BODY, 2,
                                  business_allowed=True, capability_supported=False)
        # apply_time must be the real current logical clock.
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-2', 'evt-2', BODY, 3,
                                  business_allowed=True)
        self.assertEqual(self.book.events(), [])

    def test_contract_invariants_are_enforced_and_immutable(self):
        # Allowed quorums must pairwise intersect.
        with self.assertRaises(DiscoveryError):
            self.book.register_contract('bad', (('A', 'B'), ('C', 'D')))
        # Contract replacement is out of scope.
        with self.assertRaises(DiscoveryError):
            self.book.register_contract('r', (('A', 'B'), ('A', 'C')))
        # Unknown issuers and writers are rejected at promise time.
        with self.assertRaises(DiscoveryError):
            self.book.promise('Z', 'r', 'jia', 0, 2)
        with self.assertRaises(DiscoveryError):
            self.book.promise('A', 'r', 'nobody', 0, 2)
        # Direct lease book raises its own typed error and stays independent.
        direct = WriteLeaseBook(self.db)
        with self.assertRaises(LeaseError):
            direct.promise('A', 'r', 'jia', 5, 3)
        with self.assertRaises(LeaseError):
            direct.advance(MAX_CLOCK + 1)

    def test_windows_change_with_promises_and_clock_never_extend_by_cache(self):
        self.discovery()
        self.session()
        result = self.negotiate(earliest=0, deadline=10)
        self.assertEqual(result['status'], 'pending-lease')
        # Promises arriving later make the query result change.
        self.boundary_promises_both_resources()
        self.assertEqual(
            sorted((w['writer'], w['start'], w['end'])
                   for w in self.book.authorization_windows(['r'])),
            [('jia', 1, 5), ('yi', 7, 9)])
        # Re-negotiate now that real commitments exist; the result flips to ready.
        result = self.negotiate(client='client', request_id='w-late', earliest=2, deadline=9)
        self.assertEqual(result['status'], 'ready')
        self.book.advance_clock(6)
        with self.assertRaises(DiscoveryError):
            self.book.apply_write('client', 'w-late', 'evt-late', BODY, 6,
                                  business_allowed=True)
        self.assertIsNone(self.book.event('evt-late'))

    def test_identical_request_binding_is_idempotent_in_negotiation(self):
        self.discovery()
        self.session()
        first = self.negotiate(earliest=2, deadline=9)
        again = self.negotiate(earliest=2, deadline=9)
        self.assertEqual(first['token'], again['token'])
        with self.assertRaises(DiscoveryError):
            self.negotiate(earliest=2, deadline=8)  # window changed
        with self.assertRaises(DiscoveryError):
            self.negotiate(body={'event': 'different'}, earliest=2, deadline=9)


if __name__ == '__main__':
    unittest.main()
