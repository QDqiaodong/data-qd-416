import unittest
from threading import Thread

from client import Client
from sampler import Sampler, Server, WINDOW


def feed(sampler, tag, start, count, value=lambda index: index % 32768):
    retained = {}
    for index in range(start, start + count):
        try:
            reply = sampler.apply({'op': 'sample', 'tag': tag, 'index': index,
                                   'value': value(index)})
        except ValueError:                       # the previous position may be out of range
            raise
        if reply['sample'] is not None:
            retained[index] = reply['sample']
    return retained


class LogicTests(unittest.TestCase):
    def setUp(self):
        self.sampler = Sampler(['probe', 'reference'])
        self.feeds = []

    def tearDown(self):
        for feed_marker in self.feeds:
            self.sampler.release_replay(feed_marker)

    def open(self, **fields):
        outcome = self.sampler.open_replay({'op': 'replay', **fields})
        if isinstance(outcome, tuple) and outcome[0] == 'ready':
            self.feeds.append(outcome[1])
            # Present the mmap-backed snapshot as the same four compact arrays
            # the assertions below iterate, bounded by the written length.
            snapshot = outcome[2]
            length = snapshot['length']
            return ('ready', outcome[1], (
                snapshot['indexes'][:length],
                snapshot['shared'][:length],
                snapshot['left'][:length],
                snapshot['right'][:length],
            ))
        return outcome

    def test_invalid_parameter_shapes(self):
        cases = [
            {}, {'tags': ['probe']}, {'tags': ['probe', 'reference', 'x']},
            {'tags': ['probe', 'probe']}, {'tags': ['probe', 'unknown']},
            {'tags': 'probe'}, {'start': 0, 'end': 1},
            {'tags': ['probe', 'reference'], 'start': -1, 'end': 1},
            {'tags': ['probe', 'reference'], 'start': 0, 'end': 0},
            {'tags': ['probe', 'reference'], 'start': 0, 'end': WINDOW + 1},
            {'tags': ['probe', 'reference'], 'start': True, 'end': 2},
            {'tags': ['probe', 'reference'], 'start': 0, 'end': 2.5},
            {'tags': ['probe', 'reference'], 'start': '0', 'end': 2},
            {'tags': ['probe', 'reference'], 'start': 2**53, 'end': 2**53 + 1},
            {'tags': ['probe', 'reference'], 'start': 0, 'end': 2**53 + 1},
        ]
        for fields in cases:
            self.assertEqual(self.open(**fields), 'invalid_replay', fields)

    def test_boundaries_are_accepted(self):
        self.sampler.last['probe'] = 2**53 - 2
        self.sampler.last['reference'] = 2**53 - 2
        feed(self.sampler, 'probe', 2**53 - 1, 1)
        feed(self.sampler, 'reference', 2**53 - 1, 1)
        outcome = self.open(tags=['probe', 'reference'], start=2**53 - 1, end=2**53)
        self.assertEqual(outcome[0], 'ready')
        self.assertEqual(list(outcome[2][0]), [2**53 - 1])

    def test_not_ready_until_both_sources_accept_the_end(self):
        feed(self.sampler, 'probe', 0, 3)
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=1), 'not_ready')
        feed(self.sampler, 'reference', 0, 2)
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=3), 'not_ready')
        feed(self.sampler, 'reference', 2, 1)
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=3)[0], 'ready')

    def test_expired_once_any_start_rolled_out(self):
        feed(self.sampler, 'probe', 0, WINDOW + 1)
        feed(self.sampler, 'reference', 0, WINDOW + 1)
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=2), 'expired')
        self.assertEqual(self.open(tags=['probe', 'reference'], start=1, end=2)[0], 'ready')

    def test_skipped_position_with_different_generation_still_mismatches(self):
        for tag in ('probe', 'reference'):
            feed(self.sampler, tag, 0, 3, value=lambda i: i if tag == 'probe' else 100 + i)
        self.sampler.apply({'op': 'policy', 'expected': 0, 'stride': 4})
        feed(self.sampler, 'probe', 3, 1)                 # position 3 skipped, generation 1
        self.sampler.apply({'op': 'policy', 'expected': 1, 'stride': 4})
        feed(self.sampler, 'reference', 3, 1)             # position 3 skipped, generation 2
        self.assertEqual(self.open(tags=['probe', 'reference'], start=3, end=4),
                         ('generation_mismatch', 3))
        # Even though both skipped it, the window containing it is rejected.
        self.assertEqual(self.open(tags=['reference', 'probe'], start=2, end=4),
                         ('generation_mismatch', 3))
        # Excluding position 3 replays exact generation-0 pairs.
        self.sampler.apply({'op': 'policy', 'expected': 2, 'stride': 2})
        feed(self.sampler, 'probe', 4, 2, value=lambda i: 50 + i)     # 54, 55
        feed(self.sampler, 'reference', 4, 2, value=lambda i: 60 + i)  # 64, 65
        outcome = self.open(tags=['probe', 'reference'], start=0, end=3)
        self.assertEqual(outcome[0], 'ready')
        indexes, shared, left, right = outcome[2]
        self.assertEqual(list(indexes), [0, 1, 2])
        self.assertEqual(list(shared), [0, 0, 0])
        self.assertEqual(list(left), [0, 1, 2])
        self.assertEqual(list(right), [100, 101, 102])
        # The straddling window [4, 7) compares 4 (generation 3) and 6 (generation 3).
        outcome = self.open(tags=['probe', 'reference'], start=4, end=6)
        self.assertEqual(outcome[0], 'ready')
        indexes, shared, left, right = outcome[2]
        self.assertEqual(list(indexes), [4])
        self.assertEqual(list(shared), [3])
        self.assertEqual(list(left), [54])
        self.assertEqual(list(right), [64])

    def test_window_may_cross_a_same_position_generation_switch(self):
        feed(self.sampler, 'probe', 0, 3)
        feed(self.sampler, 'reference', 0, 3)
        self.sampler.apply({'op': 'policy', 'expected': 0, 'stride': 1})
        feed(self.sampler, 'probe', 3, 2)
        feed(self.sampler, 'reference', 3, 2)
        outcome = self.open(tags=['probe', 'reference'], start=2, end=5)
        self.assertEqual(outcome[0], 'ready')
        indexes, shared, left, right = outcome[2]
        self.assertEqual(list(indexes), [2, 3, 4])
        self.assertEqual(list(shared), [0, 1, 1])
        self.assertEqual(list(left), [2, 3, 4])


    def test_replay_holds_only_positions_retained_by_both_sources(self):
        self.sampler.apply({'op': 'policy', 'expected': 0, 'stride': 3})
        feed(self.sampler, 'probe', 0, 9)
        feed(self.sampler, 'reference', 0, 9)
        outcome = self.open(tags=['reference', 'probe'], start=0, end=9)
        indexes, shared, left, right = outcome[2]
        self.assertEqual(list(indexes), [0, 3, 6])
        self.assertEqual(list(left), [0, 3, 6])     # reference is first in tags
        self.assertEqual(list(right), [0, 3, 6])

    def test_approved_snapshot_survives_policy_and_eviction(self):
        feed(self.sampler, 'probe', 0, WINDOW)
        feed(self.sampler, 'reference', 0, WINDOW, value=lambda i: -(i % 32768))
        outcome = self.open(tags=['probe', 'reference'], start=0, end=WINDOW)
        self.assertEqual(outcome[0], 'ready')
        self.sampler.apply({'op': 'policy', 'expected': 0, 'stride': 2})
        feed(self.sampler, 'probe', WINDOW, 2 * WINDOW)
        feed(self.sampler, 'reference', WINDOW, 2 * WINDOW, value=lambda i: -(i % 32768))
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=WINDOW), 'expired')
        indexes, shared, left, right = outcome[2]
        self.assertEqual(list(indexes), list(range(WINDOW)))
        self.assertEqual(set(shared), {0})
        self.assertEqual(list(left), list(range(WINDOW)))
        self.assertEqual(list(right), [-(index % 32768) for index in range(WINDOW)])

    def test_two_slots_then_busy_until_release(self):
        feed(self.sampler, 'probe', 0, 111)
        feed(self.sampler, 'reference', 0, 111)
        first = self.open(tags=['probe', 'reference'], start=0, end=100)
        second = self.open(tags=['probe', 'reference'], start=10, end=110)
        self.assertEqual(second[0], 'ready')
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=100), 'busy')
        self.sampler.release_replay(first[1])
        self.assertEqual(self.open(tags=['probe', 'reference'], start=0, end=100)[0], 'ready')


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.server = Server(0, ['probe', 'reference'])
        self.thread = Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01})
        self.thread.start()
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def client(self, rcvbuf=None):
        client = Client(self.server.server_address, rcvbuf)
        self.clients.append(client)
        return client

    def test_stream_shape_and_skipped_positions_are_omitted(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=2)
        for tag in ('probe', 'reference'):
            for index in range(6):
                writer.send('sample', tag=tag, index=index, value=index)
        reader = self.client()
        self.assertEqual(reader.open_replay(tags=['probe', 'reference'], start=0, end=6),
                         {'status': 'ready'})
        lines = reader.remaining()
        self.assertEqual(lines[-1], {'status': 'end'})
        self.assertEqual(lines[:-1], [
            {'index': 0, 'generation': 1, 'samples': [0, 0]},
            {'index': 2, 'generation': 1, 'samples': [2, 2]},
            {'index': 4, 'generation': 1, 'samples': [4, 4]},
        ])
        # A connection that saw ``end`` resumes the original protocol.
        self.assertEqual(reader.send('sample', tag='probe', index=6, value=6),
                         {'index': 6, 'generation': 1, 'sample': 6})

    def test_empty_comparable_window_still_says_ready_then_end(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=2)
        writer.send('sample', tag='probe', index=0, value=1)
        writer.send('sample', tag='probe', index=1, value=7)
        writer.send('sample', tag='reference', index=0, value=2)
        writer.send('sample', tag='reference', index=1, value=8)
        reader = self.client()
        self.assertEqual(reader.open_replay(tags=['probe', 'reference'], start=0, end=2),
                         {'status': 'ready'})
        self.assertEqual(reader.remaining(), [
            {'index': 0, 'generation': 1, 'samples': [1, 2]},
            {'status': 'end'},
        ])

    def test_error_is_one_line_and_state_continues(self):
        writer = self.client()
        writer.send('sample', tag='probe', index=0, value=1)
        reader = self.client()
        self.assertEqual(reader.open_replay(tags=['probe', 'reference'], start=0, end=1),
                         {'error': 'not_ready'})
        self.assertEqual(reader.send('sample', tag='probe', index=1, value=2),
                         {'index': 1, 'generation': 0, 'sample': 2})
        self.assertEqual(reader.send('policy', expected=0, stride=1),
                         {'generation': 1, 'stride': 1})

    def test_stalled_readers_do_not_block_live_input(self):
        writer = self.client()
        for tag in ('probe', 'reference'):
            for index in range(6000):
                writer.send('sample', tag=tag, index=index, value=index % 30000)
        slow = self.client(rcvbuf=2048)
        self.assertEqual(slow.open_replay(tags=['probe', 'reference'], start=0, end=6000),
                         {'status': 'ready'})
        other = self.client(rcvbuf=2048)
        self.assertEqual(other.open_replay(tags=['probe', 'reference'], start=0, end=6000),
                         {'status': 'ready'})
        busy = self.client()
        self.assertEqual(busy.open_replay(tags=['probe', 'reference'], start=0, end=6000),
                         {'error': 'busy'})
        writer.send('policy', expected=0, stride=2)
        self.assertEqual(writer.send('sample', tag='probe', index=6000, value=17),
                         {'index': 6000, 'generation': 1, 'sample': 17})
        # Resuming delivers exactly the frozen generation-0 pairs.
        other.remaining()
        lines = slow.remaining()
        self.assertEqual(lines[-1], {'status': 'end'})
        self.assertEqual(len(lines) - 1, 6000)
        self.assertEqual({line['generation'] for line in lines[:-1]}, {0})
        self.assertEqual([line['samples'][0] for line in lines[:-1]],
                         [index % 30000 for index in range(6000)])

    def test_disconnect_releases_the_slot(self):
        writer = self.client()
        for tag in ('probe', 'reference'):
            for index in range(4000):
                writer.send('sample', tag=tag, index=index, value=0)
        first = self.client(rcvbuf=2048)
        second = self.client(rcvbuf=2048)
        self.assertEqual(first.open_replay(tags=['probe', 'reference'], start=0, end=4000),
                         {'status': 'ready'})
        self.assertEqual(second.open_replay(tags=['probe', 'reference'], start=0, end=4000),
                         {'status': 'ready'})
        probe = self.client()
        self.assertEqual(probe.open_replay(tags=['probe', 'reference'], start=0, end=4000),
                         {'error': 'busy'})
        self.clients.remove(first)
        first.close()
        outcome = None
        for _ in range(50):
            outcome = probe.open_replay(tags=['probe', 'reference'], start=0, end=4000)
            if outcome == {'status': 'ready'}:
                break
            self.assertEqual(outcome, {'error': 'busy'})
            import time
            time.sleep(.02)
        self.assertEqual(outcome, {'status': 'ready'})


if __name__ == '__main__':
    unittest.main()
