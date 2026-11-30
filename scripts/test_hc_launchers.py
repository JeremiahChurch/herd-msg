"""Safety and status contract tests. No real agents or servers are started."""
import importlib.machinery
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent
loader = importlib.machinery.SourceFileLoader('hc_await', str(ROOT / 'hc-await'))
spec = importlib.util.spec_from_loader(loader.name, loader)
AWAIT = importlib.util.module_from_spec(spec)
loader.exec_module(AWAIT)


class Launchers(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.log = self.root / 'calls'
        hc = self.root / 'hc'
        hc.write_text('''#!/usr/bin/env python3
import json,os,sys
with open(os.environ['HC_TEST_LOG'],'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')
print(os.environ.get('HC_TEST_WAIT_RESULT' if sys.argv[1]=='wait' else 'HC_TEST_RESULT','{"terminal":{"address":"shop/t5"}}'))
sys.exit(int(os.environ.get('HC_TEST_EXIT','0')))
''')
        hc.chmod(0o700)
        for name in ('claude', 'codex'):
            stub = self.root / name
            stub.write_text('#!/bin/sh\nexit 99\n')
            stub.chmod(0o700)
        self.env = dict(os.environ, HC_BIN=str(hc), HC_TEST_LOG=str(self.log),
                        PATH=str(self.root) + ':' + os.environ.get('PATH', ''))
        self.env.pop('HC_CLAUDE_CMD', None)
        self.env.pop('HC_CODEX_CMD', None)

    def run_script(self, name, *args):
        return subprocess.run([str(ROOT / name), *args], env=self.env, capture_output=True, text=True)

    def calls(self):
        return [json.loads(x) for x in self.log.read_text().splitlines()]

    def test_codex_argv_is_safe_and_no_daemon(self):
        prompt = 'literal $(touch /tmp/should-not-exist); "text"\nnext'
        r = self.run_script('hc-spawn', '-H', 'shop', '-a', 'codex', '-l', 'review',
                            '-m', 'gpt-6.1-sol', '-e', 'high', '/folder with spaces', prompt)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.calls()[0], ['run', '--bg', '--json', '--cwd', '/folder with spaces',
                         '--on', 'shop', '--name', 'review', '--', 'codex', '--no-daemon',
                         '--no-alt-screen', '--model', 'gpt-6.1-sol', '-c',
                         'model_reasoning_effort="high"', '--', prompt])

    def test_refuses_remote_codex_and_bad_model(self):
        self.env['HC_CODEX_CMD'] = 'codex --remote unix://'
        r = self.run_script('hc-spawn', '-a', 'codex', '/tmp')
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(self.log.exists())
        r = self.run_script('hc-spawn', '-m', 'model high', '/tmp')
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(self.log.exists())

    def test_launch_failure_is_not_retried(self):
        self.env['HC_TEST_EXIT'] = '7'
        r = self.run_script('hc-spawn', '/tmp')
        self.assertEqual(r.returncode, 7)
        self.assertEqual(len(self.calls()), 1)

    def test_json_launch_error_is_not_success(self):
        self.env['HC_TEST_RESULT'] = '{"error":{"kind":"spawn_failed"}}'
        self.assertEqual(self.run_script('hc-spawn', '/tmp').returncode, 5)
        self.assertEqual(len(self.calls()), 1)

    def test_local_launch_pins_executable_and_path(self):
        r = self.run_script('hc-spawn', '-a', 'codex', '/tmp')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.calls()[0][5:10], ['--', '/usr/bin/env',
                         'PATH=' + self.env['PATH'], str(self.root / 'codex'), '--no-daemon'])

    def test_spawn_await_preserves_remote_address(self):
        self.env['HC_TEST_WAIT_RESULT'] = '{"reason":"status","ended":true,"status":"done"}'
        r = self.run_script('hc-spawn', '-H', 'shop', '--await', '/tmp')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.calls()[1], ['wait', '--json', '--timeout', '3600', '--', 'shop/t5'])

    def test_wait_requires_known_report(self):
        self.env['HC_TEST_WAIT_RESULT'] = json.dumps(dict(terminal='t1', ended=True, reason='status', status='done'))
        report = self.root / 'report'
        r = self.run_script('hc-await', 't1', '-r', str(report))
        self.assertEqual(r.returncode, 5)
        report.write_text('fail: test failed\n')
        self.assertEqual(self.run_script('hc-await', 't1', '-r', str(report)).returncode, 1)
        report.write_text('ok\nDetails\n')
        self.assertEqual(self.run_script('hc-await', 't1', '-r', str(report)).returncode, 0)
        report.write_text('probably good\n')
        self.assertEqual(self.run_script('hc-await', 't1', '-r', str(report)).returncode, 5)

    def test_wait_failure_preserved_as_transport_failure(self):
        self.env['HC_TEST_EXIT'] = '7'
        self.assertEqual(self.run_script('hc-await', 't1').returncode, 5)

    def test_wait_outcomes(self):
        for fields, expected in [
            ({'reason':'timeout','ended':False},4),
            ({'reason':'message','ended':False},6),
            ({'reason':'not_started','ended':False},3),
            ({'reason':'status','ended':True,'status':'blocked'},2),
            ({'reason':'status','ended':True,'status':'error'},1),
            ({'reason':'status','ended':True,'status':'idle'},0),
            ({'reason':'status','ended':True,'status':'done'},0),
            ({'reason':'exit','exit_code':0},0),
            ({'reason':'exit','exit_code':1},1),
            ({'reason':'exit','exit_code':None,'signal':9},1),
            ({'reason':'running'},5),
        ]:
            with self.subTest(fields=fields):
                self.assertEqual(AWAIT.verdict(fields),expected)


if __name__ == '__main__':
    unittest.main()
