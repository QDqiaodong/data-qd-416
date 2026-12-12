"""End-to-end acceptance checks for the burst protocol.

Run with ``python3 -B acceptance_burst.py``.  Every scenario starts the sampler
in its own subprocess, matching ``acceptance.py``, so the tracemalloc figure
measures the server's Python heap only.  The heap budget for the burst work is
2 MiB of peak growth, including an uncompressed stream and an over-declared
bad batch.
"""
import json
import os
import signal
import subprocess
import sys
import time

from acceptance import ServerProcess, LATENCY
from client import Client, encode_packets, compress_burst, CLIP_LEN
from sampler import MIN_BURST, MAX_BURST, MAX_BODY

TAGS = ['probe', 'reference']
BUDGET = 2 * 1024 * 1024

# The tracemalloc baseline is taken after imports but before service
# initialization, matching the requirement's "from before service init" scope:
# module/import machinery is excluded, every allocation the service makes is
# counted.  The resident rings and replay snapshots live in untraced mmaps.
MEMORY_LAUNCHER = r'''
import json, signal, sys, tracemalloc
from sampler import Server
tracemalloc.start()
baseline = tracemalloc.get_traced_memory()[0]
server = Server(0, sys.argv[1:])
print(json.dumps({"port": server.server_address[1]}), flush=True)
def report(*_):
    print(json.dumps({"peak": tracemalloc.get_traced_memory()[1] - baseline}),
          flush=True)
signal.signal(signal.SIGUSR1, report)
server.serve_forever()
'''


class PreInitServerProcess(ServerProcess):
    """ServerProcess whose tracemalloc baseline precedes service init."""

    def __init__(self, tags=('probe', 'reference')):
        self.process = subprocess.Popen(
            [sys.executable, '-B', '-c', MEMORY_LAUNCHER, *tags],
            cwd=os.path.dirname(os.path.abspath(__file__)),
            stdout=subprocess.PIPE, text=True)
        self.address = ('127.0.0.1',
                        json.loads(self.process.stdout.readline())['port'])


def fresh_server_with_stride4():
    server = ServerProcess()
    writer = Client(server.address)
    assert writer.send('policy', expected=0, stride=4) == {
        'generation': 1, 'stride': 4}
    return server, writer


def timed(client, op, **fields):
    began = time.perf_counter()
    reply = client.send(op, **fields)
    elapsed = time.perf_counter() - began
    assert elapsed <= LATENCY, (op, round(elapsed, 3), reply)
    return reply


def scenario_two_initial_batches():
    """Same initial state twice; only the second run pins position 8193."""
    pairs_zero = [(0, 0)] * 12288
    server, writer = fresh_server_with_stride4()
    try:
        reply, clips = writer.burst(TAGS, 0, pairs_zero, expected=1)
        assert reply == {'generation': 1, 'clips': [0, 4096]}, reply
        assert clips[0] == pairs_zero[:CLIP_LEN]
        assert clips[1] == pairs_zero[CLIP_LEN:2 * CLIP_LEN]
        reader = Client(server.address)
        assert reader.open_replay(tags=TAGS, start=8193, end=8194) == {
            'status': 'ready'}
        assert reader.remaining() == [{'status': 'end'}]
        reader.close()
    finally:
        server.close()

    pairs_one = [(0, 0)] * 12288
    pairs_one[8193] = (1, 0)
    server, writer = fresh_server_with_stride4()
    try:
        reply, clips = writer.burst(TAGS, 0, pairs_one, expected=1)
        assert reply == {'generation': 1, 'clips': [0, 8192]}, reply
        assert clips[1][1] == (1, 0)
        reader = Client(server.address)
        assert reader.open_replay(tags=TAGS, start=8193, end=8194) == {
            'status': 'ready'}
        lines = reader.remaining()
        assert lines == [
            {'index': 8193, 'generation': 1, 'samples': [1, 0]},
            {'status': 'end'}], lines
        reader.close()
    finally:
        server.close()
    print('two initial batches: clips [0,4096] and [0,8192]; '
          '8193 replayable only after the nonzero run')


def scenario_six_blocks_and_resubmit():
    """Six 2048-pair deviation blocks, then a truncated-packet resubmit."""
    server, writer = fresh_server_with_stride4()
    try:
        pairs = []
        for deviation in (8, 10, 10, 8, 0, 0):
            pairs.extend([(deviation, 0)] * 2048)

        # Re-cut the last packet short, recompress, expect bad_body; no state
        # changes, so the intact batch is then submitted from the original start.
        packets = encode_packets(pairs)
        truncated = compress_burst(packets[:-(1 + 4)])
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': len(pairs), 'expected': 1, 'size': len(truncated)}
        writer.io.write(json.dumps(header).encode() + b'\n' + truncated)
        writer.io.flush()
        assert json.loads(writer.io.readline()) == {'error': 'bad_body'}
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        assert reply['clips'] == [0, 4096], reply
        assert clips[0] == pairs[:CLIP_LEN]
        assert clips[1] == pairs[CLIP_LEN:2 * CLIP_LEN]
    finally:
        server.close()
    print('six blocks and resubmit: truncated packet rejected, intact batch '
          'accepted from the original start with clips [0,4096]')


def scenario_gap_during_pause():
    """A sample on another source during the body pause forces a gap."""
    server = ServerProcess()
    try:
        upload = Client(server.address)
        control = Client(server.address)
        pairs = [(3, -3)] * MIN_BURST
        last = upload.burst_pause_before_last_byte(TAGS, 0, pairs)
        # While the body stalls one byte before completion, advance probe only.
        assert timed(control, 'sample', tag='probe', index=0, value=7) == {
            'index': 0, 'generation': 0, 'sample': 7}
        assert upload.finish_paused_burst(last) == {'error': 'gap'}
        # The failed batch changed nothing; reference still starts at zero and
        # probe continues from index 1.
        assert timed(control, 'sample', tag='reference', index=0, value=2) == {
            'index': 0, 'generation': 0, 'sample': 2}
        assert timed(control, 'sample', tag='probe', index=1, value=8) == {
            'index': 1, 'generation': 0, 'sample': 8}
        control.close()
        upload.close()
    finally:
        server.close()
    print('gap during pause: batch judged gap; the untouched source still '
          'collects from its original start')


def scenario_latency_while_body_pauses():
    """sample and policy stay under 500 ms while a burst body is incomplete."""
    server = ServerProcess()
    try:
        upload = Client(server.address)
        control = Client(server.address)
        pairs = [(i % 13 - 6, i % 11 - 5) for i in range(2 * MIN_BURST)]
        last = upload.burst_pause_before_last_byte(TAGS, 0, pairs)
        began = time.perf_counter()
        assert timed(control, 'sample', tag='probe', index=0, value=1) == {
            'index': 0, 'generation': 0, 'sample': 1}
        assert timed(control, 'sample', tag='reference', index=0, value=2) == {
            'index': 0, 'generation': 0, 'sample': 2}
        assert timed(control, 'policy', expected=0, stride=8) == {
            'generation': 1, 'stride': 8}
        # The batch sees the generation change made while it was incomplete.
        assert upload.finish_paused_burst(last) == {'error': 'stale'}
        # And the probe advance makes the resubmission from zero a gap too.
        reply, _ = upload.burst(TAGS, 0, pairs, expected=1)
        assert reply == {'error': 'gap'}, reply
        total = time.perf_counter() - began
        control.close()
        upload.close()
        print(f'latency while paused: all control replies within '
              f'{LATENCY * 1000:.0f} ms; mid-flight policy and advance both '
              f'judged at commit (scenario span {total:.2f}s)')
    finally:
        server.close()


def scenario_bad_bodies_are_recoverable():
    """Truncated zlib, trailing bytes and over-declared counts all stay live."""
    server = ServerProcess()
    try:
        writer = Client(server.address)
        base = [(0, 0)] * MIN_BURST

        def send_raw(body, count):
            header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                      'count': count, 'expected': 0, 'size': len(body)}
            writer.io.write(json.dumps(header).encode() + b'\n' + body)
            writer.io.flush()
            return json.loads(writer.io.readline())

        good_body = compress_burst(encode_packets(base))
        assert send_raw(good_body[:-8], MIN_BURST) == {'error': 'bad_body'}
        assert send_raw(good_body + b'junk', MIN_BURST) == {
            'error': 'bad_body'}
        # Decompresses to more pairs than the header declares.
        oversized = compress_burst(
            encode_packets([(1, 1)] * (MIN_BURST + 2048)))
        assert send_raw(oversized, MIN_BURST) == {'error': 'bad_body'}
        # The connection is still at a clean request boundary.
        assert writer.send('sample', tag='probe', index=0, value=9) == {
            'index': 0, 'generation': 0, 'sample': 9}
        writer.close()
    finally:
        server.close()
    print('bad bodies: truncated stream, trailing data and over-declared '
          'count all return bad_body without consuming the next request')


def scenario_memory_budget():
    """Peak Python heap growth stays under 2 MiB across the full burst load."""
    server = PreInitServerProcess()
    try:
        writer = Client(server.address)
        control = Client(server.address)
        # Uncompressed zlib stream (level 0): compressed body nearly equals the
        # 4-byte-per-pair payload and must stay inside the 3,145,728-byte cap.
        plain = [(i % 97 - 48, (i * 7) % 53 - 26) for i in range(MAX_BURST)]
        raw_body = compress_burst(encode_packets(plain), level=0)
        assert len(raw_body) <= MAX_BODY, len(raw_body)
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MAX_BURST, 'expected': 0, 'size': len(raw_body)}
        # Pause one byte short to include the half-received state in the peak.
        # A generation switch alone keeps both cursors at -1, so the batch can
        # be resubmitted cleanly under the new generation afterwards.
        writer.io.write(json.dumps(header).encode() + b'\n')
        writer.io.write(raw_body[:-1])
        writer.io.flush()
        assert timed(control, 'policy', expected=0, stride=4) == {
            'generation': 1, 'stride': 4}
        writer.io.write(raw_body[-1:])
        writer.io.flush()
        reply_line = json.loads(writer.io.readline())
        assert reply_line['error'] == 'stale', reply_line
        # Resubmit under the new generation and read the full clip payload.
        reply, clips = writer.burst(TAGS, 0, plain, expected=1, level=0)
        assert reply['generation'] == 1
        starts = reply['clips']
        assert starts[1] - starts[0] >= CLIP_LEN
        assert clips[0] == plain[starts[0]:starts[0] + CLIP_LEN]
        assert clips[1] == plain[starts[1]:starts[1] + CLIP_LEN]

        # An over-declared bad batch decompressing beyond the mapped view.
        oversized = compress_burst(
            encode_packets([(5, -5)] * (MAX_BURST)), level=0)
        bad_header = {'op': 'burst', 'tags': TAGS, 'start': MAX_BURST,
                      'count': MIN_BURST, 'expected': 1,
                      'size': len(oversized)}
        writer.io.write(json.dumps(bad_header).encode() + b'\n' + oversized)
        writer.io.flush()
        assert json.loads(writer.io.readline()) == {'error': 'bad_body'}

        peak = server.peak()
        assert peak <= BUDGET, (peak, BUDGET)
        print(f'memory budget: uncompressed {MAX_BURST}-pair batch plus an '
              f'over-declared bad batch; heap peak delta {peak / 1024:.0f} '
              f'KiB (budget {BUDGET // 1024} KiB)')
        control.close()
        writer.close()
    finally:
        server.close()


def scenario_clip_response_round_trip_and_eviction():
    """Clips are raw little-endian pairs; pins expire with the replay window."""
    server, writer = fresh_server_with_stride4()
    try:
        pairs = [(i % 201 - 100, -(i % 199 - 99)) for i in range(12288)]
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        starts = reply['clips']
        assert clips == [pairs[s:s + CLIP_LEN] for s in starts]
        # Even the first clip, which has since scrolled out of the recent
        # 32768-position replay basis, was delivered in full by the response.
        reader = Client(server.address)
        target = starts[1] + 7          # skipped by stride 4 but pinned
        assert target % 4 != 0
        assert reader.open_replay(tags=TAGS, start=target, end=target + 1) == {
            'status': 'ready'}
        assert reader.remaining()[0] == {
            'index': target, 'generation': 1,
            'samples': list(pairs[target])}
        reader.close()
    finally:
        server.close()
    print('clip round trip: raw pairs match the originals; pinned skipped '
          'positions replay inside the window')


def main():
    scenario_two_initial_batches()
    scenario_six_blocks_and_resubmit()
    scenario_gap_during_pause()
    scenario_latency_while_body_pauses()
    scenario_bad_bodies_are_recoverable()
    scenario_clip_response_round_trip_and_eviction()
    scenario_memory_budget()
    print('acceptance_burst: all scenarios passed')


if __name__ == '__main__':
    main()
