import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class PracticeCLI(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.state = Path(directory.name) / 'state.sqlite'

    def invoke(self, text, session='default'):
        completed = subprocess.run(
            [sys.executable, '-m', 'agent', '--state', str(self.state), '--session', session],
            input=text, text=True, capture_output=True, timeout=30, check=True,
        )
        return [json.loads(line) for line in completed.stdout.splitlines()]

    def test_resumes_after_restart(self):
        self.assertEqual(self.invoke('3\n')[-1]['status'], 'waiting')
        response = self.invoke('4\n')[-1]
        self.assertEqual(response['status'], 'completed')
        self.assertIn('합계 7', response['text'])

    def test_sessions_do_not_share_first_input(self):
        self.invoke('3\n', 'first')
        waiting = self.invoke('4\n', 'second')[-1]
        self.assertEqual(waiting['status'], 'waiting')
        self.assertIn('합계 9', self.invoke('6\n', 'first')[-1]['text'])
        self.assertIn('합계 5', self.invoke('1\n', 'second')[-1]['text'])

    def test_invalid_second_input_and_cancel(self):
        replies = self.invoke('3\nhello\n취소\n2\n6\n')
        self.assertEqual([reply['status'] for reply in replies],
                         ['waiting', 'waiting', 'completed', 'waiting', 'completed'])
        self.assertIn('취소', replies[2]['text'])
        self.assertIn('합계 8', replies[-1]['text'])
