"""The reference check must refuse node SQL that is neither vendored nor listed,
and a profile folder pinned at the checked-out node commit that differs from it."""
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('reference_source',
                                              Path(__file__).with_name('check_reference_source.py'))
checker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(checker)

QUERY = 'pub async fn f(pool: &PgPool) {\n    sqlx::query("SELECT id FROM block WHERE hash = $1");\n}\n'


def listed(file, text, line):
    (found,) = [entry for entry in checker.statements(text) if entry[0] == line]
    return {'file': file, 'line': found[0], 'sha256': found[1], 'class': 'unsupported',
            'subcommands': ['example'], 'reason': 'test'}


class ReferenceSqlChecks(unittest.TestCase):
    def test_unlisted_sql_in_a_node_file_fails(self):
        errors = checker.scan({'node/src/new.rs': QUERY}, set(), {'statements': []})
        self.assertEqual(errors, ['node_sql_outside_reference: node/src/new.rs:2'])

    def test_vendored_listed_and_test_files_pass(self):
        sources = {'vendored.rs': QUERY, 'node/src/listed.rs': QUERY,
                   'node/src/tests.rs': QUERY, 'node/tests/it.rs': QUERY,
                   'node/src/db_tests.rs': QUERY}
        outside = {'statements': [listed('node/src/listed.rs', QUERY, 2)]}
        self.assertEqual(checker.scan(sources, {'vendored.rs'}, outside), [])

    def test_a_new_statement_in_a_listed_file_fails_and_a_removed_one_is_stale(self):
        changed = QUERY + 'fn g() { let q = r#"\nWITH\n  x AS (SELECT 1)\nSELECT * FROM x"#; }\n'
        outside = {'statements': [listed('node/src/listed.rs', QUERY, 2)]}
        self.assertEqual(checker.scan({'node/src/listed.rs': changed}, set(), outside),
                         ['node_sql_outside_reference: node/src/listed.rs:4'])
        self.assertEqual(checker.scan({'node/src/listed.rs': 'fn f() {}\n'}, set(), outside),
                         ['stale_sql_exclusion: node/src/listed.rs:2'])
        self.assertEqual(checker.scan({}, set(), outside),
                         ['stale_sql_exclusion: node/src/listed.rs'])

    def test_sql_looking_rule(self):
        for value in ['SELECT 1', 'select count(*) from information_schema.tables',
                      '\n\t\tWITH\n\t\t\ta AS (SELECT 1) SELECT * FROM a;',
                      'with a as (select 1) select * from a', 'INSERT INTO t VALUES (1)',
                      'CREATE INDEX i ON t(c)']:
            self.assertTrue(checker.sql_looking(value), value)
        for value in ['Insert key into keystore (unsafe)', 'Select the genesis UTXO',
                      'update the chain spec', 'selected', '', 'Delete from list']:
            self.assertFalse(checker.sql_looking(value), value)

    def test_literals_skip_comments_and_character_literals(self):
        text = ('// "SELECT a FROM b"\n/* "SELECT c FROM d" /* nested */ */\n'
                "let q = '\"'; let l: &'static str = \"SELECT e FROM f\";\n"
                'let r = br##"SELECT "g" FROM h"##; let s = "a\\\n    b\\x41\\u{42}";\n')
        self.assertEqual([value for _, value in checker.literals(text)],
                         ['SELECT e FROM f', 'SELECT "g" FROM h', 'abAB'])


class ProfileFolderChecks(unittest.TestCase):
    HEAD = 'a' * 40

    def errors(self, commit, upstream, encoding):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            node, profiles = root / 'node', root / 'profiles'
            (node / 'res' / 'x').mkdir(parents=True)
            (node / 'res' / 'x' / 'a.json').write_bytes(upstream)
            (node / 'reader.rs').write_text('fn read() {}\n')
            folder = profiles / 'x-node'
            folder.mkdir(parents=True)
            (folder / 'a.json').write_bytes(b'{"amount": 1}\n')
            (folder / 'source-manifest.json').write_text(json.dumps({
                'commit': commit,
                'files': {'a.json': {'source': 'res/x/a.json', 'sha256': '0' * 64}},
                'encoding_references': {'reader.rs': encoding}}))
            return checker.profile_errors(profiles, node, self.HEAD)

    def test_a_profile_file_that_differs_from_the_node_source_fails(self):
        same, encoding = b'{"amount": 1}\n', hashlib.sha256(b'fn read() {}\n').hexdigest()
        self.assertEqual(self.errors(self.HEAD, same, encoding), ([], 1))
        self.assertEqual(self.errors(self.HEAD, b'{"amount": 2}\n', encoding),
                         (['node_source_bytes_mismatch: profiles/x-node/a.json'], 1))
        self.assertEqual(self.errors(self.HEAD, same, '0' * 64),
                         (['encoding_reference_mismatch: profiles/x-node: reader.rs'], 1))
        # A folder copied at another node commit is not compared.
        self.assertEqual(self.errors('b' * 40, b'{"amount": 2}\n', '0' * 64), ([], 0))


if __name__ == '__main__':
    unittest.main()
