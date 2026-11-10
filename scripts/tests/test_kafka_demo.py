"""The parts of scripts/kafka-demo that need neither podman nor a build."""
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPTS = Path(__file__).parents[1]
SPEC = importlib.util.spec_from_file_location('kafka_demo_monitor', SCRIPTS/'kafka_demo_monitor.py')
MONITOR = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MONITOR)


def summary(**changes):
    base = dict(mode='continuous', target=10000, gen_rate=10000, drain_s=1.0, checkpoint_ms=1000,
                in_records=100, out_records=100)
    base.update(changes)
    return base


class VerdictTests(unittest.TestCase):
    def test_classifies_a_run(self):
        self.assertEqual(MONITOR.verdict(summary()), 'keeps up')
        self.assertEqual(MONITOR.verdict(summary(drain_s=6.5)), 'falls behind')
        self.assertEqual(MONITOR.verdict(summary(gen_rate=8000)), 'generator-limited')
        self.assertEqual(MONITOR.verdict(summary(out_records=99)), 'INCOMPLETE')
        self.assertEqual(MONITOR.verdict(summary(out_records=101)), 'DUPLICATES')
        self.assertEqual(MONITOR.verdict(summary(mode='bounded', drain_s=None)), 'complete')


class TableTests(unittest.TestCase):
    def render(self, summaries):
        with tempfile.TemporaryDirectory() as directory:
            paths = []
            for i, s in enumerate(summaries):
                full = dict(cpu_avg_pct=10, cpu_peak_pct=20, rss_avg_mb=10, rss_peak_mb=12, threads=5,
                            lat_p50_ms=1, lat_p99_ms=2, lat_n=3, broker_cpu_avg_pct=None,
                            out_rate=100, **s)
                path = Path(directory)/f'{i}.json'
                path.write_text(__import__('json').dumps(full))
                paths.append(str(path))
            import contextlib, io
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                status = MONITOR.table(type('Args', (), {'json': paths})())
            return status, out.getvalue()

    def test_groups_rates_by_verdict_and_fails_an_incomplete_run(self):
        ok, bad = summary(target=1000), summary(target=2000, drain_s=30)
        status, text = self.render([ok, bad])
        self.assertEqual(status, 0)
        self.assertIn('keeps up: 1000', text)
        self.assertIn('falls behind: 2000', text)
        status, _ = self.render([ok, summary(target=3000, out_records=1, drain_s=None)])
        self.assertEqual(status, 1)


class PayloadTests(unittest.TestCase):
    def rows(self, size):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'payload.csv'
            args = type('Args', (), {'record_size': size, 'rows': 50, 'out': str(path)})()
            MONITOR.payload(args)
            return path.read_text().splitlines()

    def test_rows_have_the_source_schema_and_the_requested_size(self):
        rows = self.rows(100)
        self.assertEqual(len(rows), 50)
        for row in rows:
            self.assertEqual(len(row), 100)
            fields = row.split(',')
            self.assertEqual(len(fields), 4)
            self.assertTrue(fields[0].isdigit())
        self.assertEqual(len({row.split(',')[0] for row in rows}), 50)


class UsageTests(unittest.TestCase):
    def run_script(self, *args):
        env = dict(os.environ, PATH='/usr/bin:/bin')
        return subprocess.run([str(SCRIPTS/'kafka-demo'), *args], capture_output=True, text=True,
                              env=env)

    def test_help_documents_the_options(self):
        result = self.run_script('-h')
        self.assertEqual(result.returncode, 0)
        for option in ('--rate', '--sweep', '--duration', '--mode', '--no-build'):
            self.assertIn(option, result.stdout)

    def test_invalid_parameters_are_rejected_before_anything_starts(self):
        for args in (['--rate', '0'], ['--rate', 'x'], ['--duration', '1'], ['--mode', 'x'],
                     ['--sweep', '1000,,2'], ['--sweep', '1000,1000'], ['--delivery', 'none'], ['--bogus'],
                     ['--duration', 'x'], ['--rate', '08'], ['--record-size', '10'],
                     ['--probe-rate', '0'], ['--sample-interval', '10', '--duration', '20']):
            result = self.run_script(*args)
            self.assertEqual(result.returncode, 2, args)
            self.assertIn('kafka-demo:', result.stderr)


if __name__ == '__main__':
    unittest.main()
