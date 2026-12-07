"""A quiet barrier must reset on host I/O and must fail closed on backlog."""
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collect_core import Collection, wait_for_quiet_io


class SteadyStateTests(unittest.TestCase):
    def test_io_requires_consecutive_quiet_samples_and_records_them(self):
        values = [0, 0, 200_000, 200_000, 200_000, 200_000]
        with patch('collect_core.host_io', side_effect=[(x, 0) for x in values]), \
             patch('collect_core.time.sleep'):
            samples = wait_for_quiet_io(seconds=6, quiet_seconds=3)
        self.assertEqual(len(samples), 5)
        self.assertEqual(samples[-1]['quiet_seconds'], 3)

    def test_io_timeout_is_an_error(self):
        with patch('collect_core.host_io', return_value=(0, 1)), patch('collect_core.time.sleep'):
            with self.assertRaisesRegex(RuntimeError, 'I/O'):
                wait_for_quiet_io(seconds=3, quiet_seconds=3)

    def test_barrier_waits_for_both_sinks_and_records_zero_backlog(self):
        with TemporaryDirectory() as tmp:
            stack = Collection.__new__(Collection)
            stack.evidence = Path(tmp)
            expected = {'a', 'b'}
            with patch.object(stack, 'bronze_records', side_effect=[{'a': {}}, dict.fromkeys(expected)]), \
                 patch.object(stack, 'hot_times', return_value=dict.fromkeys(expected, 1)), \
                 patch('collect_core.time.sleep'), \
                 patch('collect_core.wait_for_quiet_io', return_value=[{'quiet_seconds': 3}]), \
                 patch('collect_core.wait_for_quiet_jvm', return_value=[{'quiet_seconds': 3}]):
                stack.steady_state(expected, 'mixed')
            import json
            report = json.loads((Path(tmp) / 'steady-state-mixed.json').read_text())
            self.assertEqual(report['backlog'], {'cold': 0, 'hot': 0})
            self.assertEqual(len(report['drain_samples']), 2)

    def test_jvm_barrier_resets_while_compiler_is_busy(self):
        from collect_core import wait_for_quiet_jvm
        counters = [(0, 0), (10, 10_000_000), (90, 20_000_000),
                    (95, 30_000_000), (95, 40_000_000), (95, 50_000_000)]
        def metrics():
            compiler, cpu = counters.pop(0)
            return (f'jvm_compilation_time_ms_total{{compiler="jit"}} {compiler}\n'
                    f'process_cpu_time_ns_total {cpu}\n').encode()
        with patch('collect_core.time.sleep'), patch('collect_core.time.monotonic', side_effect=range(10)):
            samples = wait_for_quiet_jvm(metrics, seconds=6, quiet_seconds=3)
        self.assertEqual(len(samples), 5)
        self.assertEqual(samples[-1]['quiet_seconds'], 3)
