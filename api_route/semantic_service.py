"""Finite local API models with real object effects; no semantic route planner."""
import hashlib
import json
from .discovery import DiscoveryError


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


class SemanticService:
    def __init__(self, db):
        self.db = db
        db.executescript('''
        CREATE TABLE IF NOT EXISTS semantic_models(
            model TEXT PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS semantic_objects(
            object_id TEXT PRIMARY KEY, model TEXT NOT NULL, state TEXT NOT NULL,
            revision INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS semantic_reads(
            read_id TEXT PRIMARY KEY, object_id TEXT NOT NULL, version TEXT NOT NULL,
            result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS semantic_effects(
            operation_id TEXT PRIMARY KEY, request TEXT NOT NULL, result TEXT NOT NULL);
        ''')

    def register(self, model_id, model):
        body = encoded(model)
        digest = hashlib.sha256(body.encode('utf-8')).hexdigest()
        old = self.db.execute('SELECT * FROM semantic_models WHERE model=?', (model_id,)).fetchone()
        if old:
            if old['body'] != body:
                raise DiscoveryError('model identity changed')
            return old['digest']
        if not model.get('states') or not model.get('views') or not model.get('actions'):
            raise DiscoveryError('finite states, views and actions required')
        states = set(model['states'])
        for view in model['views'].values():
            if set(view) != states:
                raise DiscoveryError('view must cover every canonical state')
        for action in model['actions']:
            if action['version'] not in model['views']:
                raise DiscoveryError('action version absent')
            seen = set()
            for source, parameter, destination in action['rows']:
                key = source, encoded(parameter)
                if source not in states or destination not in states or key in seen:
                    raise DiscoveryError('invalid or nondeterministic native action table')
                seen.add(key)
        with self.db:
            self.db.execute('INSERT INTO semantic_models VALUES (?,?,?)', (model_id, body, digest))
        return digest

    def model(self, model_id):
        row = self.db.execute('SELECT * FROM semantic_models WHERE model=?', (model_id,)).fetchone()
        if row is None:
            raise DiscoveryError('model not found')
        return json.loads(row['body']), row['digest']

    def create(self, object_id, model_id, state):
        model, digest = self.model(model_id)
        if state not in model['states']:
            raise DiscoveryError('canonical state absent')
        with self.db:
            self.db.execute('INSERT INTO semantic_objects VALUES (?,?,?,1)', (object_id, model_id, state))

    def inspect(self, object_id):
        row = self.db.execute('SELECT * FROM semantic_objects WHERE object_id=?', (object_id,)).fetchone()
        if row is None:
            raise DiscoveryError('object absent')
        model, digest = self.model(row['model'])
        return dict(object_id=object_id, model=row['model'], model_digest=digest, state=row['state'],
                    canonical=model['states'][row['state']], revision=row['revision'])

    def replace_state(self, object_id, state):
        obj = self.inspect(object_id)
        model, digest = self.model(obj['model'])
        if state not in model['states']:
            raise DiscoveryError('replacement state absent')
        with self.db:
            self.db.execute('UPDATE semantic_objects SET state=?,revision=revision+1 WHERE object_id=?',
                            (state, object_id))
        return self.inspect(object_id)

    def read(self, read_id, object_id, version):
        old = self.db.execute('SELECT * FROM semantic_reads WHERE read_id=?', (read_id,)).fetchone()
        if old:
            if (old['object_id'], old['version']) != (object_id, version):
                raise DiscoveryError('read identity changed')
            return json.loads(old['result'])
        obj = self.inspect(object_id)
        model, digest = self.model(obj['model'])
        if version not in model['views']:
            raise DiscoveryError('view unsupported')
        result = dict(object_id=object_id, model_digest=digest, version=version,
                      body=model['views'][version][obj['state']], revision=obj['revision'])
        with self.db:
            self.db.execute('INSERT INTO semantic_reads VALUES (?,?,?,?)',
                            (read_id, object_id, version, encoded(result)))
        return result

    def apply(self, operation_id, object_id, model_digest, version, action_name, parameter, guard):
        request = encoded([object_id, model_digest, version, action_name, parameter, guard])
        old = self.db.execute('SELECT * FROM semantic_effects WHERE operation_id=?', (operation_id,)).fetchone()
        if old:
            if old['request'] != request:
                raise DiscoveryError('operation identity changed')
            return json.loads(old['result'])
        obj = self.inspect(object_id)
        model, digest = self.model(obj['model'])
        if model_digest != digest:
            raise DiscoveryError('semantic model differs')
        action = next((a for a in model['actions'] if (a['version'], a['name']) == (version, action_name)), None)
        if action is None or guard.get('kind') not in action['guards']:
            raise DiscoveryError('native action or guard unsupported')
        if guard['kind'] == 'revision':
            permitted = guard.get('revision') == obj['revision']
        elif guard['kind'] == 'projection':
            actual = model['views'][guard['version']][obj['state']]
            permitted = all(actual.get(k) == v for k, v in guard['expected'].items())
        else:
            raise DiscoveryError('unknown guard')
        destination = next((dst for src, param, dst in action['rows']
                            if src == obj['state'] and encoded(param) == encoded(parameter)), None)
        status = 'applied' if permitted and destination is not None else 'conflict'
        with self.db:
            if status == 'applied':
                self.db.execute('UPDATE semantic_objects SET state=?,revision=revision+1 WHERE object_id=?',
                                (destination, object_id))
            result = dict(operation_id=operation_id, status=status, before=obj,
                          after=self.inspect(object_id), version=version, action=action_name)
            self.db.execute('INSERT INTO semantic_effects VALUES (?,?,?)',
                            (operation_id, request, encoded(result)))
        return result
