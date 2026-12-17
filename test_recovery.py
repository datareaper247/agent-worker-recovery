import unittest
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from threading import Barrier

from recovery import Queue


class Recovery(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = folder.name + '/jobs.db'
        self.now = 0
        self.q = Queue(self.path, lambda: self.now)
        self.q.submit('x')

    def test_expiry_boundary_and_same_worker_restart(self):
        first = self.q.claim('x', 'w')
        self.now = 29
        self.assertIsNone(self.q.claim('x', 'b'))
        self.now = 30
        self.assertFalse(self.q.finish(first, 'done'))
        restarted = Queue(self.path, lambda: self.now)
        second = restarted.claim('x', 'w')
        for action in ('failed', 'queued', 'done'):
            self.assertFalse(self.q.finish(first, action))
        self.assertTrue(restarted.finish(second, 'done'))
        self.assertFalse(restarted.finish(second, 'done'))
        self.now = 500
        self.assertIsNone(self.q.claim('x', 'w'))
        self.assertEqual(self.q.state('x'), ('done', 2))

    def test_quota_retry(self):
        first = self.q.claim('x', 'a')
        self.assertFalse(self.q.finish(first._replace(worker='b'), 'failed'))
        self.assertTrue(self.q.finish(first, 'queued'))
        second = self.q.claim('x', 'b')
        self.assertFalse(self.q.finish(first, 'failed'))
        self.assertTrue(self.q.finish(second, 'failed'))
        self.assertIsNone(self.q.claim('x', 'c'))

    def test_race(self):
        self.q.claim('x', 'lost')
        self.now = 31
        gate = Barrier(8, timeout=10)

        def compete(i):
            gate.wait()
            return self.q.claim('x', str(i))

        with ThreadPoolExecutor(8) as pool:
            winners = list(filter(None, pool.map(compete, range(8))))
        self.assertEqual(len(winners), 1)
        self.assertEqual(winners[0].attempt, 2)
        self.assertTrue(self.q.finish(winners[0], 'done'))

    def test_invalid_claims(self):
        for worker, ttl in [('', 30), ('w', 0), ('w', -1), ('w', True)]:
            with self.assertRaises(ValueError):
                self.q.claim('x', worker, ttl)
        self.assertEqual(self.q.state('x'), ('queued', 0))
