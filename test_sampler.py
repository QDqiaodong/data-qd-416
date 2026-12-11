import unittest
from demo import connected, main, sample


class SamplerTests(unittest.TestCase):
    def test_live_change(self):
        main()

    def test_bad_policy_does_not_advance_generation(self):
        with connected() as send:
            self.assertIn('error', send('policy', expected=0, stride=0))
            self.assertIn('error', send('policy', expected=1, stride=2))
            self.assertEqual(sample(send, 0)['generation'], 0)

    def test_sources_keep_independent_absolute_index(self):
        with connected() as send:
            sample(send, 0)
            sample(send, 1)
            send('policy', expected=0, stride=3)
            self.assertEqual(sample(send, 0, 'reference')['sample'], 10)
            self.assertIsNone(sample(send, 2)['sample'])
            self.assertEqual(sample(send, 3)['sample'], 13)
