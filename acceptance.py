"""End-to-end acceptance checks for the replay protocol.

Run with ``python3 -B acceptance.py``.  Each scenario starts the sampler in its own
subprocess so the tracemalloc figure describes the server's Python heap only,
never the test client's buffering.
"""
import json
import os
import signal
import subprocess
import sys
import time

from client import Client
from sampler import WINDOW

BUDGET = 4 * 1024 * 1024
LATENCY = .5

LAUNCHER = r'''
import json, signal, sys, tracemalloc
from sampler import Server
tracemalloc.start()
baseline = tracemalloc.get_traced_memory()[0]
server = Server(0, sys.argv[1:])
print(json.dumps({"port": server.server_address[1]}), flush=True)
def report(*_):
    print(json.dumps({"peak": tracemalloc.get_traced_memory()[1] - baseline}), flush=True)
signal.signal(signal.SIGUSR1, report)
server.serve_forever()
'''


class ServerProcess:
    def __init__(self, tags=('probe', 'reference')):
        self.process = subprocess.Popen(
            [sys.executable, '-B', '-c', LAUNCHER, *tags],
            cwd=os.path.dirname(os.path.abspath(__file__)),
            stdout=subprocess.PIPE, text=True)
        self.address = ('127.0.0.1', json.loads(self.process.stdout.readline())['port'])

    def peak(self):
        self.process.send_signal(signal.SIGUSR1)
        return json.loads(self.process.stdout.readline())['peak']

    def close(self):
        self.process.terminate()
        self.process.wait(5)


def fill(client, tag, count, start=0, value=lambda index: index % 32768):
    """Feed count samples in batches and validate every reply."""
    for base in range(start, start + count, 2048):
        batch = range(base, min(base + 2048, start + count))
        replies = client.submit([{'op': 'sample', 'tag': tag, 'index': index,
                                  'value': value(index)} for index in batch])
        for index, reply in zip(batch, replies):
            assert reply['index'] == index, reply


def timed(client, op, **fields):
    began = time.perf_counter()
    reply = client.send(op, **fields)
    elapsed = time.perf_counter() - began
    assert elapsed <= LATENCY, (op, round(elapsed, 3), reply)
    return reply


def drain(client, expected=None):
    lines = client.remaining()
    assert lines[-1] == {'status': 'end'}, lines[-1:]
    if expected is not None:
        assert lines[:-1] == expected, (len(lines), lines[:3], lines[-3:])
    return lines[:-1]


def scenario_mismatch():
    """Both sources skip one position, accepted under different generations."""
    server = ServerProcess()
    try:
        writer = Client(server.address)
        fill(writer, 'probe', 3, value=lambda i: 100 + i)
        fill(writer, 'reference', 3, value=lambda i: 200 + i)
        writer.send('policy', expected=0, stride=4)
        writer.send('sample', tag='probe', index=3, value=1)       # generation 1, skipped
        writer.send('policy', expected=1, stride=4)
        writer.send('sample', tag='reference', index=3, value=2)   # generation 2, skipped
        writer.send('policy', expected=2, stride=1)                 # generation 3
        fill(writer, 'probe', 1, start=4, value=lambda i: 104)
        fill(writer, 'reference', 1, start=4, value=lambda i: 204)

        reader = Client(server.address)
        bad = reader.open_replay(tags=['probe', 'reference'], start=2, end=5)
        assert bad == {'error': 'generation_mismatch', 'index': 3}, bad
        assert reader.open_replay(tags=['reference', 'probe'], start=3, end=4) == {
            'error': 'generation_mismatch', 'index': 3}
        good = reader.open_replay(tags=['probe', 'reference'], start=4, end=5)
        assert good == {'status': 'ready'}, good
        assert drain(reader) == [{'index': 4, 'generation': 3, 'samples': [104, 204]}]

        # Rejection left cursors and generation untouched; a comparable window pairs
        # the straddling positions exactly.
        assert timed(writer, 'sample', tag='probe', index=5, value=105) == {
            'index': 5, 'generation': 3, 'sample': 105}
        assert timed(writer, 'sample', tag='reference', index=5, value=205) == {
            'index': 5, 'generation': 3, 'sample': 205}
        assert timed(writer, 'policy', expected=3, stride=3) == {'generation': 4, 'stride': 3}
        fill(writer, 'probe', 2, start=6, value=lambda i: 100 + i)
        fill(writer, 'reference', 2, start=6, value=lambda i: 200 + i)
        comparable = reader.open_replay(tags=['probe', 'reference'], start=4, end=7)
        assert comparable == {'status': 'ready'}, comparable
        assert drain(reader) == [
            {'index': 4, 'generation': 3, 'samples': [104, 204]},
            {'index': 5, 'generation': 3, 'samples': [105, 205]},
            {'index': 6, 'generation': 4, 'samples': [106, 206]},
        ]
        writer.close()
    finally:
        server.close()


def scenario_load():
    """One resident window, two half-window-offset replays stalled, live advance.

    Two full-length replays whose starts differ by half a window cannot both be
    resident: their union spans 1.5 windows while each source keeps one.  The
    scenario fills one window, opens the longest two windows whose starts differ
    by half a window and leaves them unread, then switches stride and advances two
    complete retention windows while they stay stalled.
    """
    server = ServerProcess()
    try:
        writer = Client(server.address)
        control = Client(server.address)
        fill(writer, 'probe', WINDOW)                               # generation 0, stride 1
        fill(writer, 'reference', WINDOW, value=lambda i: -(i % 32768))

        first = Client(server.address, rcvbuf=2048)
        second = Client(server.address, rcvbuf=2048)
        assert first.open_replay(tags=['probe', 'reference'], start=0, end=WINDOW) == {
            'status': 'ready'}
        assert second.open_replay(tags=['probe', 'reference'],
                                  start=WINDOW // 2, end=WINDOW) == {'status': 'ready'}
        crowded = Client(server.address)
        assert crowded.open_replay(tags=['probe', 'reference'], start=0, end=WINDOW) == {
            'error': 'busy'}

        started = time.monotonic()
        assert timed(control, 'policy', expected=0, stride=2) == {
            'generation': 1, 'stride': 2}
        fill(writer, 'probe', 2 * WINDOW, start=WINDOW)
        fill(writer, 'reference', 2 * WINDOW, start=WINDOW, value=lambda i: -(i % 32768))
        last = 3 * WINDOW - 1
        assert timed(writer, 'sample', tag='probe', index=last + 1, value=7) == {
            'index': last + 1, 'generation': 1, 'sample': 7}
        assert timed(control, 'sample', tag='reference', index=last + 1, value=8) == {
            'index': last + 1, 'generation': 1, 'sample': 8}
        elapsed = time.monotonic() - started
        assert elapsed < 30, elapsed

        expected = [{'index': index, 'generation': 0,
                     'samples': [index % 32768, -(index % 32768)]}
                    for index in range(WINDOW)]
        drain(first, expected)
        drain(second, expected[WINDOW // 2:])

        peak = server.peak()
        assert peak <= BUDGET, (peak, BUDGET)
        print(f'load: stalled readers advanced two windows in {elapsed:.1f}s; '
              f'server heap peak delta {peak / 1024:.0f} KiB (budget {BUDGET // 1024} KiB)')

        # Old ranges rolled out; the approved replays still delivered their snapshot.
        expired = Client(server.address)
        assert expired.open_replay(tags=['probe', 'reference'], start=0, end=1) == {
            'error': 'expired'}
        assert expired.open_replay(tags=['probe', 'reference'],
                                   start=WINDOW // 2, end=WINDOW) == {'error': 'expired'}
        # Finished slots are reusable.
        reused = Client(server.address)
        assert reused.open_replay(tags=['probe', 'reference'],
                                  start=2 * WINDOW + 1, end=last + 2) == {'status': 'ready'}
        drain(reused)
        writer.close()
    finally:
        server.close()


def scenario_disconnect():
    """A replay interrupted by reader disconnect frees its slot."""
    server = ServerProcess()
    try:
        writer = Client(server.address)
        fill(writer, 'probe', 6000)
        fill(writer, 'reference', 6000)
        watched = Client(server.address, rcvbuf=1024)
        assert watched.open_replay(tags=['probe', 'reference'], start=0, end=6000) == {
            'status': 'ready'}
        other = Client(server.address, rcvbuf=1024)
        assert other.open_replay(tags=['probe', 'reference'], start=0, end=6000) == {
            'status': 'ready'}
        probe = Client(server.address)
        assert probe.open_replay(tags=['probe', 'reference'], start=0, end=6000) == {
            'error': 'busy'}
        watched.close()
        deadline = time.monotonic() + 5
        while True:
            reply = probe.open_replay(tags=['probe', 'reference'], start=0, end=6000)
            if reply == {'status': 'ready'}:
                break
            assert reply == {'error': 'busy'}, reply
            assert time.monotonic() < deadline, 'disconnected replay never released its slot'
            time.sleep(.02)
        drain(probe)
        other.close()
        writer.close()
    finally:
        server.close()


def main():
    scenario_mismatch()
    scenario_load()
    scenario_disconnect()
    print('acceptance: all scenarios passed')


if __name__ == '__main__':
    main()
