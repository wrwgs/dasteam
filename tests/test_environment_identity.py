import unittest

from dasteam.queue.environment_identity import environment_identity, queue_origin_environment_identity
from dasteam.queue.mirror import MirrorError


class EnvironmentIdentityTests(unittest.TestCase):
    def setUp(self):
        self.key = b'k' * 32

    def test_fingerprint_covers_effective_values_and_is_keyed(self):
        env = {'PATH': '/bin', 'QUEUE_ID': 'one', 'TOKEN': 'secret'}
        result = environment_identity(env, key=self.key)
        self.assertNotIn('secret', result)
        self.assertEqual(result, environment_identity(dict(reversed(list(env.items()))), key=self.key))
        self.assertNotEqual(result, environment_identity({**env, 'QUEUE_ID': 'two'}, key=self.key))
        self.assertNotEqual(result, environment_identity(env, key=b'z' * 32))

    def test_exclusions_are_explicit_and_bound_into_the_fingerprint(self):
        first = {'PATH': '/bin', 'QUEUE_ID': 'one'}
        second = {'PATH': '/bin', 'QUEUE_ID': 'two'}
        ignored = frozenset({'QUEUE_ID'})
        self.assertEqual(environment_identity(first, key=self.key, ignored=ignored),
                         environment_identity(second, key=self.key, ignored=ignored))
        self.assertNotEqual(environment_identity(first, key=self.key, ignored=ignored),
                            environment_identity(first, key=self.key, ignored=frozenset()))
        self.assertNotEqual(environment_identity(first, key=self.key, ignored=ignored),
                            environment_identity(first, key=self.key, ignored=ignored | {'MISSING'}))

    def test_invalid_environment_fails_closed(self):
        for env in ({'': 'x'}, {'A=B': 'x'}, {'A': 'x\0y'}, {'A': 1}):
            with self.subTest(env=env), self.assertRaises(MirrorError):
                environment_identity(env, key=self.key)
        with self.assertRaises(MirrorError):
            environment_identity({'A': 'x'}, key=b'short')
        with self.assertRaises(MirrorError):
            environment_identity({'A': 'x'}, key=self.key, ignored=frozenset({'BAD=NAME'}))

    def test_verified_queue_values_exclude_only_their_actual_names(self):
        first = {'QUEUE_ID': 'job-one', 'VQ_ID': 'job-one', 'QUEUE_CUSTOM': 'user-one', 'PATH': '/bin'}
        next_job = {**first, 'QUEUE_ID': 'job-two', 'VQ_ID': 'job-two'}
        def identity(env):
            return queue_origin_environment_identity(env, key=self.key,
                injected={name: env[name] for name in ('QUEUE_ID', 'VQ_ID')})
        self.assertEqual(identity(first), identity(next_job))
        self.assertNotEqual(identity(first), identity({**next_job, 'QUEUE_CUSTOM': 'user-two'}))
        self.assertNotEqual(identity(first), identity({**next_job, 'PATH': '/other'}))
        with self.assertRaises(MirrorError):
            queue_origin_environment_identity(first, key=self.key, injected={'QUEUE_ID': 'wrong'})
        with self.assertRaises(MirrorError):
            queue_origin_environment_identity(first, key=self.key, injected={'QUEUE_CUSTOM': 'user-one'})
        with self.assertRaises(MirrorError):
            queue_origin_environment_identity({**first, 'QUEUE_WHO': 'Alice'}, key=self.key,
                                              injected={'QUEUE_WHO': 'Alice'})


if __name__ == '__main__':
    unittest.main()
