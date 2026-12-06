# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Offline controls for discovered module execution; no Rust process is launched."""
from pathlib import Path
import tempfile
import unittest

source = Path(__file__).with_name('run_verified_module.py')
module = {'__name__': 'verified_module_controls', '__file__': str(source)}
exec(compile(source.read_bytes(), str(source), 'exec'), module)
Failure = module['ModuleFailure']


def listing(names):
    return ''.join(f'{name}: test\n' for name in names) + f'\n{len(names)} tests, 0 benchmarks\n'


def result(names):
    count = len(names)
    return (f'running {count} ' + ('test' if count == 1 else 'tests') + '\n'
            + ''.join(f'test {name} ... ok\n' for name in names)
            + f'\ntest result: ok. {count} passed; 0 failed; 0 ignored; 0 measured; 99 filtered out; finished in 0.01s\n')


class ModuleControls(unittest.TestCase):
    names = ['owner::tests::first', 'owner::tests::second']

    def call(self, outputs, **options):
        calls = []
        def runner(command, env):
            calls.append(command)
            self.assertNotIn('RUST_TEST_NOCAPTURE', env)
            self.assertEqual(env['CARGO_TERM_COLOR'], 'never')
            value = outputs[len(calls)-1]
            if isinstance(value, Exception):
                raise value
            return value
        with tempfile.TemporaryDirectory() as directory:
            names = module['verify_module']('owner::tests::', 2, Path(directory) / 'control.log', runner=runner, **options)
        return names, calls

    def good(self):
        return [listing(self.names), listing([]), result(self.names)]

    def test_exact_set_passes_and_capture_is_forced(self):
        names, calls = self.call(self.good())
        self.assertEqual(names, set(self.names))
        self.assertEqual(calls[0][-4:], ['--', '--list', '--color', 'never'])
        self.assertIn('--ignored', calls[1])
        self.assertIn('--test-threads=1', calls[2])
        self.assertTrue(all('--locked' in c and '--lib' in c for c in calls))

    def test_both_listings_keep_the_default_summary_format(self):
        _, calls = self.call(self.good())
        for command in calls[:2]:
            self.assertIn('--list', command)
            self.assertNotIn('--format', command)

    def test_added_controls_all_execute(self):
        names = self.names + ['owner::tests::added']
        self.assertEqual(self.call([listing(names), listing([]), result(names)])[0], set(names))

    def test_interleaved_child_output_does_not_hide_a_pass(self):
        values = self.good()
        values[2] = values[2].replace('first ... ok', 'first ... child message\nok')
        self.call(values)

    def test_zero_selection_is_refused(self):
        with self.assertRaises(Failure): self.call([listing([])])

    def test_minimum_is_retained(self):
        with self.assertRaises(Failure): self.call([listing(self.names[:1])])

    def test_duplicate_discovery_is_refused(self):
        with self.assertRaises(Failure): self.call([listing([self.names[0], self.names[0]])])

    def test_wrong_module_is_refused(self):
        with self.assertRaises(Failure): self.call([listing(['other::first', 'other::second'])])

    def test_substring_module_is_refused(self):
        with self.assertRaises(Failure):
            self.call([listing(['foreignowner::tests::first', 'foreignowner::tests::second'])])

    def test_discovery_summary_cannot_lie(self):
        with self.assertRaises(Failure): self.call([listing(self.names).replace('2 tests,', '3 tests,')])

    def test_ignored_control_is_refused(self):
        with self.assertRaises(Failure): self.call([listing(self.names), listing(self.names[:1])])

    def test_failed_cargo_is_refused(self):
        with self.assertRaises(Failure): self.call([*self.good()[:2], Failure('Cargo exited 101')])

    def test_missing_runtime_name_is_refused(self):
        values = self.good(); values[2] = result(self.names[:1])
        with self.assertRaises(Failure): self.call(values)

    def test_wrong_runtime_name_is_refused(self):
        values = self.good(); values[2] = values[2].replace('owner::tests::second', 'owner::tests::foreign')
        with self.assertRaises(Failure): self.call(values)

    def test_duplicate_runtime_name_is_refused(self):
        values = self.good(); values[2] = values[2].replace('test owner::tests::second', 'test owner::tests::first')
        with self.assertRaises(Failure): self.call(values)

    def test_ignored_execution_is_refused(self):
        values = self.good(); values[2] = values[2].replace('2 passed; 0 failed; 0 ignored', '1 passed; 0 failed; 1 ignored')
        with self.assertRaises(Failure): self.call(values)

    def test_extra_summary_is_refused(self):
        values = self.good(); values[2] += 'test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n'
        with self.assertRaises(Failure): self.call(values)

    def test_extra_running_header_is_refused(self):
        values = self.good(); values[2] += 'running 2 tests\n'
        with self.assertRaises(Failure): self.call(values)

    def test_feature_modes_are_forwarded(self):
        _, calls = self.call(self.good(), features='metadata-consensus')
        self.assertTrue(all('--features' in c and 'metadata-consensus' in c for c in calls))
        _, calls = self.call(self.good(), all_features=True)
        self.assertTrue(all('--all-features' in c for c in calls))

    def test_conflicting_feature_modes_are_refused(self):
        with self.assertRaises(Failure): self.call([], features='metadata-consensus', all_features=True)


if __name__ == '__main__':
    unittest.main()
