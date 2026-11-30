"""Federated, budgeted resource listings over real native page receipts."""

import sqlite3
import unittest

from api_route.discovery import DiscoveryError
from api_route.router import RouteBook


def obj(uid):
    return dict(uid=uid, value=uid.upper())


class FederatedListTests(unittest.TestCase):
    """Three clusters, three revisions each, two migrations, six objects max."""

    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.book = RouteBook(self.db)
        # Real list capability at every candidate revision.
        for cluster in ('A', 'B', 'C'):
            for revision in (1, 2, 3):
                self.book.sample(cluster, revision, revision * 10,
                                 {'widgets': {'v1': ['get', 'list']}}, True)
        # A3 and B3 need two pages each under page size 2; the middle
        # revisions cost the same so the budget exposes 3/1 and 1/3 only.
        self.publish('A', 1, ['a1'])
        self.publish('A', 2, ['a1', 'a2', 'a3'])
        self.publish('A', 3, ['a1', 'a2', 'a3'])
        self.publish('B', 1, ['b1'])
        self.publish('B', 2, ['b1', 'b2', 'b3'])
        self.publish('B', 3, ['b1', 'b2', 'b3'])
        # C is the extra cluster used by the migration fixtures.
        self.publish('C', 1, ['c1'])
        self.publish('C', 2, ['c1', 'c2', 'c3'])
        self.publish('C', 3, ['c1', 'c2', 'c3'])

    def tearDown(self):
        self.db.close()

    def publish(self, cluster, revision, uids):
        self.book.sample_list(cluster, revision, 'widgets', 'n', 'v1', 2,
                              [obj(u) for u in uids])

    def route(self, request='q', clusters=('A', 'B'), budget=3, version='v1',
              resource='widgets', namespace='n', client='alice', page_size=2):
        return self.book.list_route(client, request, resource, namespace, version,
                                    list(clusters), budget, page_size)

    def execute(self, result, plan, attempt='t1', client='alice'):
        """Fetch every page, driven only by real native receipt cursors."""
        request = result['request_id']
        self.book.start_list_attempt(client, request, attempt, result['cut'])
        pending = [step['cluster'] for step in plan]
        cursors = {cluster: None for cluster in pending}
        done = set()
        receipt_no = 0
        state = None
        # Follow each cluster's real next cursor until the terminal page.
        while pending:
            for cluster in list(pending):
                if cluster in done:
                    continue
                receipt_no += 1
                state = self.book.list_fetch(client, request, attempt,
                                             f'{attempt}-r{receipt_no}', cluster,
                                             cursors[cluster])
                page = self._last_page(attempt, cluster)
                cursors[cluster] = page['next']
                if page['next'] is None:
                    done.add(cluster)
                    pending.remove(cluster)
        return state

    def _last_page(self, attempt, cluster):
        rows = self.book.discovery.attempt_pages(attempt)
        pages = [r['page'] for r in rows if r['cluster'] == cluster]
        return pages[-1]

    def _last_next(self, attempt, cluster):
        return self._last_page(attempt, cluster)['next']

    # -- budgeted three-page selections ---------------------------------- #

    def test_three_page_budget_favors_first_cluster(self):
        picked = self.route(clusters=('A', 'B'), budget=3)
        self.assertEqual(picked['cut'], {'A': 3, 'B': 1})
        self.assertEqual(picked['estimated_cost'], 3)
        # Both alternate cuts exist, so the caller may choose.
        cuts = [c['cut'] for c in picked['candidates']]
        self.assertIn({'A': 1, 'B': 3}, cuts)
        self.assertIn({'A': 3, 'B': 1}, cuts)
        # The four-page cut is not offered under a three-page budget.
        self.assertNotIn({'A': 3, 'B': 3}, cuts)

        done = self.execute(picked, picked['plan'])
        self.assertTrue(done['result']['complete'])
        self.assertEqual([u for u, _ in done['result']['objects']],
                         ['a1', 'a2', 'a3', 'b1'])
        self.assertEqual(done['charged_pages'], 3)

    def test_three_page_budget_can_favor_second_cluster(self):
        picked = self.route(request='q2', clusters=('B', 'A'), budget=3)
        self.assertEqual(picked['cut'], {'B': 3, 'A': 1})
        done = self.execute(picked, picked['plan'])
        self.assertTrue(done['result']['complete'])
        self.assertEqual([u for u, _ in done['result']['objects']],
                         ['a1', 'b1', 'b2', 'b3'])
        self.assertEqual(done['charged_pages'], 3)

    def test_four_page_cut_is_not_granted(self):
        result = self.route(request='q3', budget=3)
        # A3/B3 needs four pages, so it is not an offered cut.
        cuts = [c['cut'] for c in result['candidates']]
        self.assertNotIn({'A': 3, 'B': 3}, cuts)
        self.assertIn({'A': 3, 'B': 1}, cuts)

    def test_equal_revision_numbers_are_not_added_together(self):
        # A3/B1 and A1/B3 are incomparable; neither is collapsed by 1+3 == 3+1.
        picked = self.route(request='q4', budget=3)
        cuts = [c['cut'] for c in picked['candidates']]
        self.assertEqual(len(cuts), 2)
        self.assertNotIn({'A': 2, 'B': 2}, cuts)  # genuinely dominated

    def test_stale_cut_does_not_displace_fresher_choice(self):
        picked = self.route(request='q5', budget=3)
        self.assertNotEqual(picked['cut'], {'A': 1, 'B': 1})

    # -- declared migrations --------------------------------------------- #

    def migration_fixture(self):
        # The migration scenario uses its own clusters so the base fixture's
        # revisions and snapshots stay untouched.  D1/D2 are the source and
        # target; x is present at D1 rev1, deleted at rev2, added at D2 rev2.
        # The third revisions are larger so that, under a two-page budget,
        # the only delivered cut is the one that installs the whole migration.
        self.publish('D1', 1, ['x', 'p'])
        self.publish('D1', 2, ['p'])
        self.publish('D1', 3, ['p', 'q', 'r'])
        self.publish('D2', 1, [])
        self.publish('D2', 2, ['x'])
        self.publish('D2', 3, ['x', 'y', 'z'])
        for cluster in ('D1', 'D2'):
            for revision in (1, 2, 3):
                self.book.sample(cluster, revision, revision * 10,
                                 {'widgets': {'v1': ['get', 'list']}}, True)
        self.book.declare_migration('m-x', 'x', 'D1', 2, 'D2', 2)

    def test_migration_half_cuts_are_rejected(self):
        self.migration_fixture()
        result = self.route(request='m1', clusters=('D1', 'D2'), budget=2)
        cuts = [c['cut'] for c in result['candidates']]
        # D1 rev2 deletes x and D2 rev1 never added it: forbidden (lost x).
        self.assertNotIn({'D1': 2, 'D2': 1}, cuts)
        # D1 rev1 still has x and D2 rev2 has it again: forbidden (duplicated x).
        self.assertNotIn({'D1': 1, 'D2': 2}, cuts)
        # Legal cuts stop before both ends, or include both ends.  Both are
        # inside budget here; the freshest is the one that installs the move.
        self.assertEqual(result['cut'], {'D1': 2, 'D2': 2})

    def test_migration_lands_exactly_once(self):
        self.migration_fixture()
        result = self.route(request='m2', clusters=('D1', 'D2'), budget=2)
        self.assertEqual(result['cut'], {'D1': 2, 'D2': 2})
        done = self.execute(result, result['plan'])
        self.assertTrue(done['result']['complete'])
        uids = [u for u, _ in done['result']['objects']]
        self.assertEqual(uids, ['p', 'x'])

    def test_migration_stops_before_both_ends_when_budget_forbids(self):
        self.migration_fixture()
        # Even stopping before both ends costs one page per cluster.
        result = self.route(request='m3', clusters=('D1', 'D2'), budget=1)
        self.assertEqual(result['status'], 'budget-insufficient')
        self.assertIsNone(result['cut'])

    def test_half_migration_is_not_chosen_even_if_cheapest(self):
        self.migration_fixture()
        # D1 rev1/D2 rev1 is the cheapest legal cut but is dominated by the
        # cut that installs the migration, so it is never delivered alone.
        result = self.route(request='m4', clusters=('D1', 'D2'), budget=2)
        cuts = [c['cut'] for c in result['candidates']]
        self.assertNotIn({'D1': 1, 'D2': 1}, cuts)
        self.assertEqual(result['cut'], {'D1': 2, 'D2': 2})

    def test_attempt_cannot_start_on_a_forged_cut(self):
        result = self.route(request='h1', clusters=('A', 'B'), budget=3)
        with self.assertRaises(DiscoveryError):
            self.book.start_list_attempt('alice', 'h1', 't1', {'A': 3, 'B': 3})

    def test_duplicate_page_does_not_count_as_complete(self):
        result = self.route(request='d1', clusters=('A', 'B'), budget=3)
        book = self.book
        book.start_list_attempt('alice', 'd1', 't1', result['cut'])
        book.list_fetch('alice', 'd1', 't1', 'r1', 'A')
        cursor = self._last_next('t1', 'A')
        book.list_fetch('alice', 'd1', 't1', 'r2', 'A', cursor)
        # Re-fetch the same continuation under a new identity: the chain now
        # contains a repeated page and must not be treated as complete.
        state = book.list_fetch('alice', 'd1', 't1', 'r2b', 'A', cursor)
        self.assertFalse(state['result']['complete'])
        self.assertTrue(any('contiguous' in p or 'repeated' in p or 'terminal' in p
                            for p in state['result']['problems']))

    # -- expiry spends the budget and forbids splicing ------------------- #

    def test_expired_suffix_cannot_be_completed_or_spliced(self):
        result = self.route(request='e1', clusters=('A', 'B'), budget=3)
        self.assertEqual(result['cut'], {'A': 3, 'B': 1})
        cut = result['cut']
        book = self.book
        book.start_list_attempt('alice', 'e1', 't1', cut)

        a_first = book.list_fetch('alice', 'e1', 't1', 'r-a1', 'A')
        a_cursor = self._last_next('t1', 'A')
        self.assertEqual(a_first['charged_pages'], 1)
        b_done = book.list_fetch('alice', 'e1', 't1', 'r-b1', 'B')
        self.assertEqual(b_done['charged_pages'], 2)
        self.assertFalse(b_done['result']['complete'])

        # Retention floor rises above A's selected revision.
        book.paged.floor('A', 4)
        expired = book.list_fetch('alice', 'e1', 't1', 'r-a2', 'A', a_cursor)
        self.assertEqual(expired['charged_pages'], 3)
        self.assertEqual(expired['state'], 'incomplete')
        self.assertFalse(expired['result']['complete'])
        # Seen objects are preserved for the operator even though unfinished.
        # a1 and a2 are the verified prefix of A3; b1 is B's complete page.
        self.assertEqual([u for u, _ in expired['result']['seen_objects']],
                         ['a1', 'a2', 'b1'])
        self.assertTrue(expired['result']['problems'])

        # A new attempt cannot win a free retry: the budget is spent.
        book.start_list_attempt('alice', 'e1', 't2', cut)
        with self.assertRaises(DiscoveryError):
            book.list_fetch('alice', 'e1', 't2', 'r-a3', 'A')

        # Discovery still advertises list for A, but that cannot revive the
        # retry: the same logical query keeps its stored incomplete result.
        retried = self.route(request='e1', clusters=('A', 'B'), budget=3)
        first = next(a for a in retried['attempts'] if a['attempt_id'] == 't1')
        self.assertEqual(first['state'], 'incomplete')
        self.assertFalse(first['result']['complete'])
        self.assertEqual(retried['charged_pages'], 3)

    def test_expiry_does_not_merge_old_first_page_with_new_context(self):
        result = self.route(request='e2', clusters=('A', 'B'), budget=3)
        book = self.book
        book.start_list_attempt('alice', 'e2', 't1', result['cut'])
        book.list_fetch('alice', 'e2', 't1', 'r-a1', 'A')
        old_cursor = self._last_next('t1', 'A')
        book.paged.floor('A', 4)
        # A brand new negotiation picks the new revision and must not accept
        # the old context's cursor.
        fresh = self.route(request='e3', clusters=('A', 'B'), budget=3)
        self.assertEqual(fresh['cut'], {'A': 3, 'B': 1})
        book.start_list_attempt('alice', 'e3', 't2', fresh['cut'])
        with self.assertRaises(DiscoveryError):
            book.list_fetch('alice', 'e3', 't2', 'r-new', 'A', old_cursor)

    # -- completed result survives later expiry -------------------------- #

    def test_completed_result_is_not_rewritten_by_later_expiry(self):
        result = self.route(request='done1', clusters=('A', 'B'), budget=3)
        done = self.execute(result, result['plan'])
        self.assertTrue(done['result']['complete'])
        exact = dict(done['result'])

        # Raise the floor and publish newer objects afterwards.
        self.book.paged.floor('A', 4)
        self.publish('A', 4, ['a1', 'a2', 'a3', 'a4'])
        persisted = self.book.list_audit('alice', 'done1')
        self.assertEqual(persisted['attempts'][0]['result']['complete'], True)
        self.assertEqual(persisted['attempts'][0]['result']['objects'],
                         exact['objects'])
        # The old result proves its own exact revisions, not later objects.
        self.assertNotIn('a4', [u for u, _ in persisted['attempts'][0]['result']['objects']])
        self.assertEqual(persisted['charged_pages'], 3)

        # Retrying the same logical query returns the stored complete result
        # without fetching again.
        again = self.route(request='done1', clusters=('A', 'B'), budget=3)
        self.assertEqual(again['attempts'][0]['state'], 'complete')
        self.assertEqual(again['attempts'][0]['result']['objects'], exact['objects'])
        self.assertEqual(again['charged_pages'], 3)

        # A new logical query selects the newly available revisions, not the
        # ones the completed list proved.
        fresh = self.route(request='done2', clusters=('A', 'B'), budget=3)
        self.assertEqual(fresh['cut'], {'A': 4, 'B': 1})
        self.assertEqual(fresh['charged_pages'], 0)

    # -- capability and scope evidence ----------------------------------- #

    def test_list_capability_is_required_for_every_cluster(self):
        self.book.sample('E', 1, 20, {'widgets': {'v1': ['get']}}, True)
        result = self.route(request='cap1', clusters=('A', 'E'), budget=3)
        self.assertEqual(result['status'], 'deferred')
        self.assertIsNone(result['cut'])

    def test_partial_discovery_defers(self):
        self.book.sample('E', 1, 20, {}, False)
        result = self.route(request='cap2', clusters=('A', 'E'), budget=3)
        self.assertEqual(result['status'], 'deferred')

    def test_scope_change_rejects_old_context(self):
        result = self.route(request='s1', clusters=('A', 'B'), budget=3)
        self.book.start_list_attempt('alice', 's1', 't1', result['cut'])
        first = self.book.list_fetch('alice', 's1', 't1', 'r-s1', 'A')
        cursor = self._last_next('t1', 'A')
        # A different version for the same request identity is refused.
        with self.assertRaises(DiscoveryError):
            self.route(request='s1', clusters=('A', 'B'), budget=3, version='v2')
        # A fetch identity changed in the same context is refused.
        with self.assertRaises(DiscoveryError):
            self.book.list_fetch('alice', 's1', 't1', 'r-s1', 'A', cursor)

    def test_empty_snapshot_needs_a_real_terminal_page(self):
        self.book.sample('E', 1, 20, {'widgets': {'v1': ['get', 'list']}}, True)
        self.publish('E', 1, [])
        result = self.route(request='z1', clusters=('E',), budget=1)
        self.assertEqual(result['cut'], {'E': 1})
        self.book.start_list_attempt('alice', 'z1', 't1', result['cut'])
        state = self.book.list_fetch('alice', 'z1', 't1', 'r-z1', 'E')
        self.assertTrue(state['result']['complete'])
        self.assertEqual(state['result']['objects'], [])
        self.assertEqual(state['charged_pages'], 1)

    def test_page_budget_counts_each_native_identity_once(self):
        result = self.route(request='p1', clusters=('A', 'B'), budget=3)
        self.book.start_list_attempt('alice', 'p1', 't1', result['cut'])
        self.book.list_fetch('alice', 'p1', 't1', 'r1', 'A')
        # Re-sending the same native fetch identity reads the old receipt and
        # does not debit again, but it is also not a fresh page for the chain.
        state = self.book.list_fetch('alice', 'p1', 't1', 'r1', 'A')
        self.assertEqual(state['charged_pages'], 1)
        self.assertFalse(state['result']['complete'])

    def test_caller_cannot_supply_objects_or_complete(self):
        result = self.route(request='f1', clusters=('A', 'B'), budget=3)
        self.book.start_list_attempt('alice', 'f1', 't1', result['cut'])
        # Smuggle fake evidence through the fetch call; the API has no such
        # parameters, so the only accepted truth is the native receipt.
        state = self.book.list_fetch('alice', 'f1', 't1', 'r-f1', 'A')
        self.assertFalse(state['result']['complete'])
        self.assertEqual(state['result']['objects'], [])
        # Only the genuine first page is visible; no caller-supplied object
        # or complete flag can enter the evidence.
        self.assertEqual([u for u, _ in state['result']['seen_objects']], ['a1', 'a2'])

    def test_budget_is_not_reset_by_a_new_attempt(self):
        result = self.route(request='b1', clusters=('A', 'B'), budget=2)
        self.book.start_list_attempt('alice', 'b1', 't1', result['cut'])
        self.book.list_fetch('alice', 'b1', 't1', 'r-b1', 'A')
        self.book.list_fetch('alice', 'b1', 't1', 'r-b2', 'B')
        # A separate attempt may read the same already-paid native receipt
        # without a second debit, but cannot buy a fresh page beyond budget.
        self.book.start_list_attempt('alice', 'b1', 't2', result['cut'])
        state = self.book.list_fetch('alice', 'b1', 't2', 'r-b1', 'A')
        self.assertEqual(state['charged_pages'], 2)
        with self.assertRaises(DiscoveryError):
            self.book.list_fetch('alice', 'b1', 't2', 'r-b3', 'A', self._last_next('t2', 'A'))


if __name__ == '__main__':
    unittest.main()
