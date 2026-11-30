import sqlite3
import unittest
from api_route.discovery import DiscoveryError
from api_route.semantic_service import SemanticService


def cpu_model():
    states = {f'{m}-{n}': {'milli': m, 'note': n}
              for m in (1000, 1500, 1700, 2000, 2500, 2700) for n in ('x', 'y')}
    rounded = {sid: {'units': data['milli'] // 1000} for sid, data in states.items()}
    fine = {sid: dict(data) for sid, data in states.items()}
    set_rows = [[sid, {'units': 2}, '2000-' + value['note']] for sid, value in states.items()]
    inc_rows = [[sid, {'delta': 1000}, f"{value['milli'] + 1000}-{value['note']}"]
                for sid, value in states.items() if value['milli'] < 2000]
    fine_rows = [[sid, {'milli': target, 'note': note}, f'{target}-{note}']
                 for sid in states for target in (2000, 2500, 2700) for note in ('x', 'y')]
    return dict(states=states, views={'rounded': rounded, 'fine': fine}, actions=[
        dict(version='rounded', name='set', guards=['revision'], rows=set_rows),
        dict(version='fine', name='increment', guards=['projection'], rows=inc_rows),
        dict(version='fine', name='set', guards=['revision'], rows=fine_rows)])


class SemanticServiceTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.service = SemanticService(self.db)
        self.model = cpu_model()
        self.digest = self.service.register('cpu', self.model)
        self.service.create('o', 'cpu', '1500-x')

    def tearDown(self):
        self.db.close()

    def test_views_do_not_reveal_same_information(self):
        self.assertEqual(self.service.read('r', 'o', 'rounded')['body'], {'units': 1})
        self.assertEqual(self.service.read('f', 'o', 'fine')['body'], {'milli': 1500, 'note': 'x'})

    def test_native_rounded_set_really_discards_fraction(self):
        result = self.service.apply('w', 'o', self.digest, 'rounded', 'set', {'units': 2},
                                    {'kind': 'revision', 'revision': 1})
        self.assertEqual(result['after']['canonical'], {'milli': 2000, 'note': 'x'})

    def test_increment_preserves_fraction_and_other_field(self):
        self.service.replace_state('o', '1500-y')
        result = self.service.apply('w', 'o', self.digest, 'fine', 'increment', {'delta': 1000},
                                    {'kind': 'projection', 'version': 'rounded', 'expected': {'units': 1}})
        self.assertEqual(result['after']['canonical'], {'milli': 2500, 'note': 'y'})

    def test_full_revision_guard_conflicts_after_note_update(self):
        read = self.service.read('f', 'o', 'fine')
        self.service.replace_state('o', '1500-y')
        result = self.service.apply('w', 'o', self.digest, 'fine', 'set', {'milli': 2500, 'note': 'x'},
                                    {'kind': 'revision', 'revision': read['revision']})
        self.assertEqual(result['status'], 'conflict')
        self.assertEqual(self.service.inspect('o')['canonical'], {'milli': 1500, 'note': 'y'})

    def test_repeated_effect_does_not_increment_new_state(self):
        guard = {'kind': 'projection', 'version': 'rounded', 'expected': {'units': 1}}
        result = self.service.apply('w', 'o', self.digest, 'fine', 'increment', {'delta': 1000}, guard)
        self.service.replace_state('o', '2500-y')
        self.assertEqual(result, self.service.apply('w', 'o', self.digest, 'fine', 'increment', {'delta': 1000}, guard))
        self.assertEqual(self.service.inspect('o')['canonical'], {'milli': 2500, 'note': 'y'})

    def test_changed_model_or_effect_identity_rejected(self):
        with self.assertRaises(DiscoveryError):
            self.service.apply('w', 'o', 'bad', 'fine', 'increment', {'delta': 1000},
                               {'kind': 'projection', 'version': 'rounded', 'expected': {'units': 1}})
        bad = cpu_model()
        bad['views']['rounded']['1500-x'] = {'units': 2}
        with self.assertRaises(DiscoveryError):
            self.service.register('cpu', bad)

    def test_projection_guard_not_permitted_by_full_set_action(self):
        with self.assertRaises(DiscoveryError):
            self.service.apply('w', 'o', self.digest, 'fine', 'set', {'milli': 2500, 'note': 'x'},
                               {'kind': 'projection', 'version': 'rounded', 'expected': {'units': 1}})
