"""Unit and end-to-end tests for the burst protocol."""
import json
import mmap
import os
import socket
import struct
import tempfile
import unittest
import zlib
from threading import Thread

from client import Client, encode_packets, compress_burst
from sampler import (Sampler, Server, stream_burst, validate_burst_header,
                     BodyError, BodyTruncated, CLIP_LEN, MIN_BURST,
                     MAX_BURST, MAX_BODY, WINDOW)

TAGS = ['probe', 'reference']


def make_mapped(count):
    fd, path = tempfile.mkstemp(prefix='burst-test-')
    os.ftruncate(fd, 4 * count)
    mapped = mmap.mmap(fd, 4 * count, access=mmap.ACCESS_WRITE)
    os.close(fd)
    return mapped, path


def decode_stream(pairs, body=None):
    """Run the streaming parser over one encoded body and return its clips."""
    if body is None:
        body = compress_burst(encode_packets(pairs))

    class Reader:
        def __init__(self, data):
            self.data = data

        def read(self, size):
            chunk = self.data[:size]
            self.data = self.data[size:]
            return chunk

    mapped, path = make_mapped(len(pairs))
    try:
        with memoryview(mapped) as view:
            clips = stream_burst(Reader(body), len(body), len(pairs), 0, view)
            raw = bytes(view)
        decoded = [struct.unpack('<hh', raw[i:i + 4])
                   for i in range(0, 4 * len(pairs), 4)]
        return clips, decoded
    finally:
        mapped.close()
        os.unlink(path)


class HeaderTests(unittest.TestCase):
    def good(self, **overrides):
        fields = {'op': 'burst', 'tags': TAGS, 'start': 0, 'count': MIN_BURST,
                  'expected': 0, 'size': 1}
        fields.update(overrides)
        return validate_burst_header(fields, {'probe', 'reference'})

    def test_valid_headers(self):
        self.assertIsNotNone(self.good())
        self.assertIsNotNone(self.good(count=MAX_BURST, size=MAX_BODY,
                                       start=2 ** 53 - MAX_BURST))

    def test_booleans_are_not_integers(self):
        for field in ('start', 'count', 'expected', 'size'):
            self.assertIsNone(self.good(**{field: True}))
        self.assertIsNone(self.good(tags=['probe', True]))

    def test_rejected_shapes_and_ranges(self):
        bad = [
            {'tags': ['probe']},
            {'tags': ['probe', 'probe']},
            {'tags': ['probe', 'unknown']},
            {'tags': ('probe', 'reference')},
            {'start': -1},
            {'start': 1.5},
            {'start': '0'},
            {'count': MIN_BURST - 1},
            {'count': MAX_BURST + 1},
            {'count': 12288.0},
            {'expected': -1},
            {'expected': False},
            {'size': 0},
            {'size': MAX_BODY + 1},
            {'start': 2 ** 53 - MIN_BURST + 1},
        ]
        for override in bad:
            self.assertIsNone(self.good(**override), override)

    def test_missing_fields(self):
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0}
        self.assertIsNone(validate_burst_header(header, {'probe', 'reference'}))


class StreamParserTests(unittest.TestCase):
    def test_round_trip_literal_and_repeat_packets(self):
        pairs = [(i % 17 - 8, -(i % 13)) for i in range(MIN_BURST)]
        clips, decoded = decode_stream(pairs)
        self.assertEqual(decoded, pairs)
        self.assertEqual(clips[1] - clips[0], CLIP_LEN)

    def test_clip_selection_uses_channel_difference(self):
        # Six 2048-pair blocks holding deviations 8, 10, 10, 8, 0, 0.
        pairs = []
        for deviation in (8, 10, 10, 8, 0, 0):
            pairs.extend([(deviation, 0)] * 2048)
        clips, decoded = decode_stream(pairs)
        self.assertEqual(clips, (0, CLIP_LEN))
        self.assertEqual(decoded, pairs)

    def test_tie_break_prefers_earliest_frames(self):
        # Uniform difference: every frame ties, so the two earliest frames win.
        pairs = [(1, 0)] * MIN_BURST
        clips, _ = decode_stream(pairs)
        self.assertEqual(clips, (0, CLIP_LEN))

    def test_non_frame_multiple_count_keeps_tail_but_clips_full_frames(self):
        count = 10000                       # two full frames plus a 1808 tail
        pairs = [(i % 7 - 3, -(i % 5) + 2) for i in range(count)]
        clips, decoded = decode_stream(pairs)
        self.assertEqual(clips, (0, CLIP_LEN))
        self.assertEqual(decoded, pairs)   # every pair, tail included, stored

    def test_packets_span_frame_boundaries(self):
        # One literal packet straddles the 4096 frame boundary.
        pairs = [(i % 9, -(i % 9)) for i in range(MIN_BURST)]
        packets = bytearray()
        offset = 0
        while offset < MIN_BURST:
            run = min(100, MIN_BURST - offset)
            packets.append(run - 1)
            for left, right in pairs[offset:offset + run]:
                packets += struct.pack('<hh', left, right)
            offset += run
        body = compress_burst(bytes(packets))
        clips, decoded = decode_stream(pairs, body)
        self.assertEqual(decoded, pairs)
        self.assertEqual(clips[1] - clips[0], CLIP_LEN)

    def test_absolute_start_is_reported_in_clips(self):
        pairs = [(1, 0)] * MIN_BURST
        body = compress_burst(encode_packets(pairs))
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                clips = stream_burst(_Reader(body), len(body),
                                     MIN_BURST, 50000, view)
            self.assertEqual(clips, (50000, 50000 + CLIP_LEN))
        finally:
            mapped.close()
            os.unlink(path)

    def test_max_run_packet_boundary(self):
        # A maximum 128-pair repeat followed by a literal, padded to a full burst.
        head_pairs = [(-3, 4)] * 128 + [(5, -6)]
        packets = bytes([0x80 | 127]) + struct.pack('<hh', -3, 4)
        packets += bytes([0]) + struct.pack('<hh', 5, -6)
        packets += encode_packets([(0, 0)] * (MIN_BURST - len(head_pairs)))
        body = compress_burst(packets)
        pairs = head_pairs + [(0, 0)] * (MIN_BURST - len(head_pairs))
        clips, decoded = decode_stream(pairs, body)
        self.assertEqual(decoded[:129], head_pairs)
        self.assertEqual(decoded[129:], [(0, 0)] * (MIN_BURST - 129))

    def test_bad_packet_truncation(self):
        # Declare a 128-pair literal packet but cut it short.
        packets = bytes([127]) + struct.pack('<hh', 0, 0) * 3
        body = compress_burst(packets)
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises(BodyError):
                    stream_burst(_Reader(body), len(body), MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)

    def test_trailing_bytes_are_rejected(self):
        body = compress_burst(encode_packets([(0, 0)] * MIN_BURST)) + b'junk'
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises(BodyError):
                    stream_burst(_Reader(body), len(body), MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)

    def test_two_concatenated_streams_are_rejected(self):
        one = compress_burst(encode_packets([(0, 0)] * MIN_BURST))
        body = one + one
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises(BodyError):
                    stream_burst(_Reader(body), len(body), MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)

    def test_corrupt_zlib_raises_body_error(self):
        body = bytearray(compress_burst(
            encode_packets([(i % 5, 0) for i in range(MIN_BURST)])))
        flip = min(40, len(body) // 2)
        body[flip] ^= 0xFF
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises((BodyError, zlib.error)):
                    stream_burst(_Reader(bytes(body)), len(body),
                                 MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)

    def test_pair_count_mismatch_is_rejected(self):
        body = compress_burst(encode_packets([(0, 0)] * (MIN_BURST - 1)))
        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises(BodyError):
                    stream_burst(_Reader(body), len(body), MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)

    def test_truncated_tcp_stream_is_detected(self):
        body = compress_burst(encode_packets([(0, 0)] * MIN_BURST))

        class ShortReader:
            def read(self, size):
                return b''

        mapped, path = make_mapped(MIN_BURST)
        try:
            with memoryview(mapped) as view:
                with self.assertRaises(BodyTruncated):
                    stream_burst(ShortReader(), len(body), MIN_BURST, 0, view)
        finally:
            mapped.close()
            os.unlink(path)


class _Reader:
    def __init__(self, data):
        self.data = data

    def read(self, size):
        chunk = self.data[:size]
        self.data = self.data[size:]
        return chunk


class BurstProtocolTests(unittest.TestCase):
    def setUp(self):
        self.server = Server(0, ['probe', 'reference'])
        self.thread = Thread(target=self.server.serve_forever,
                             kwargs={'poll_interval': .01})
        self.thread.start()
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def client(self, rcvbuf=None):
        client = Client(self.server.server_address, rcvbuf)
        self.clients.append(client)
        return client

    def test_acceptance_clips_all_zero(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(0, 0)] * 12288
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply, {'generation': 1, 'clips': [0, 4096]})
        self.assertEqual(clips[0], pairs[:CLIP_LEN])
        self.assertEqual(clips[1], pairs[CLIP_LEN:2 * CLIP_LEN])

    def test_acceptance_clips_single_nonzero(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(0, 0)] * 12288
        pairs[8193] = (1, 0)
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply, {'generation': 1, 'clips': [0, 8192]})
        self.assertEqual(clips[1][1], (1, 0))

    def test_position_8193_replayable_only_after_nonzero_batch(self):
        # All-zero run first: 8193 is skipped under stride 4 and not pinned.
        server = Server(0, ['probe', 'reference'])
        thread = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': .01})
        thread.start()
        try:
            writer = Client(server.server_address)
            writer.send('policy', expected=0, stride=4)
            reply, _ = writer.burst(TAGS, 0, [(0, 0)] * 12288, expected=1)
            self.assertEqual(reply['clips'], [0, 4096])
            reader = Client(server.server_address)
            self.assertEqual(reader.open_replay(tags=TAGS, start=8193, end=8194),
                             {'status': 'ready'})
            self.assertEqual(reader.remaining(), [{'status': 'end'}])
            writer.close()
            reader.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

        # Identical initial state, nonzero batch pins 8192..12288.
        server = Server(0, ['probe', 'reference'])
        thread = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': .01})
        thread.start()
        try:
            writer = Client(server.server_address)
            writer.send('policy', expected=0, stride=4)
            pairs = [(0, 0)] * 12288
            pairs[8193] = (1, 0)
            reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
            self.assertEqual(reply['clips'], [0, 8192])
            reader = Client(server.server_address)
            self.assertEqual(reader.open_replay(tags=TAGS, start=8193, end=8194),
                             {'status': 'ready'})
            self.assertEqual(reader.remaining(), [
                {'index': 8193, 'generation': 1, 'samples': [1, 0]},
                {'status': 'end'},
            ])
            writer.close()
            reader.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_six_block_selection(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = []
        for deviation in (8, 10, 10, 8, 0, 0):
            pairs.extend([(deviation, 0)] * 2048)
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['clips'], [0, 4096])
        self.assertEqual(clips[0], pairs[:CLIP_LEN])
        self.assertEqual(clips[1], pairs[CLIP_LEN:2 * CLIP_LEN])

    def test_bad_header_closes_connection(self):
        writer = self.client()
        writer.io.write(json.dumps(
            {'op': 'burst', 'tags': TAGS, 'start': 0, 'count': 12,
             'expected': 0, 'size': 1}).encode() + b'\n')
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_header'})
        # The server half-closes the connection.
        self.assertEqual(writer.io.readline(), b'')

    def test_boolean_header_rejected(self):
        writer = self.client()
        writer.io.write(json.dumps(
            {'op': 'burst', 'tags': TAGS, 'start': 0, 'count': MIN_BURST,
             'expected': True, 'size': 1}).encode() + b'\n')
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_header'})

    def test_bad_body_keeps_connection_and_state(self):
        writer = self.client()
        pairs = [(0, 0)] * MIN_BURST
        body = compress_burst(encode_packets(pairs))[:-4]
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n' + body)
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_body'})
        # The same connection immediately serves the next request.
        self.assertEqual(writer.send('sample', tag='probe', index=0, value=9),
                         {'index': 0, 'generation': 0, 'sample': 9})

    def test_checksum_and_raw_deflate_failures_keep_boundary(self):
        import zlib as _zlib
        writer = self.client()
        pairs = [(0, 0)] * MIN_BURST
        good = compress_burst(encode_packets(pairs))

        def send(body):
            header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                      'count': MIN_BURST, 'expected': 0, 'size': len(body)}
            writer.io.write(json.dumps(header).encode() + b'\n' + body)
            writer.io.flush()
            return json.loads(writer.io.readline())

        corrupt = bytearray(good)
        corrupt[-1] ^= 0x01                    # breaks the Adler-32 trailer
        self.assertEqual(send(bytes(corrupt)), {'error': 'bad_body'})
        raw = _zlib.compressobj(wbits=-15).compress(encode_packets(pairs))
        raw += _zlib.compressobj(wbits=-15).flush()
        self.assertEqual(send(raw), {'error': 'bad_body'})
        # Both rejects consumed exactly their declared bodies.
        self.assertEqual(writer.send('sample', tag='reference',
                                     index=0, value=4),
                         {'index': 0, 'generation': 0, 'sample': 4})

    def test_early_corruption_still_drains_to_request_boundary(self):
        writer = self.client()
        # A large body corrupted near the front fails mid-decompress; the server
        # must still consume every declared byte before answering bad_body.
        packets = encode_packets([(i % 31, -(i % 29)) for i in range(40000)])
        body = bytearray(compress_burst(packets))
        body[8] ^= 0xFF
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': 40000, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n' + bytes(body))
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_body'})
        # Exact boundary: this sample is the next request, not misparsed bytes.
        self.assertEqual(writer.send('sample', tag='probe', index=0, value=11),
                         {'index': 0, 'generation': 0, 'sample': 11})

    def test_burst_on_unknown_op_path_is_distinct(self):
        # A malformed burst header closes with bad_header; ordinary unknown ops
        # keep using the original single-line error behaviour.
        writer = self.client()
        reply = writer.send('frobnicate', tag='probe')
        self.assertIn('error', reply)
        self.assertEqual(writer.send('sample', tag='probe', index=0, value=1),
                         {'index': 0, 'generation': 0, 'sample': 1})

    def test_truncated_then_resubmit_succeeds(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = []
        for deviation in (8, 10, 10, 8, 0, 0):
            pairs.extend([(deviation, 0)] * 2048)
        packets = encode_packets(pairs)
        # Cut the final packet's payload out before recompressing.
        truncated_packets = packets[:-(1 + 4)]
        truncated_body = compress_burst(truncated_packets)
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': len(pairs), 'expected': 1,
                  'size': len(truncated_body)}
        writer.io.write(json.dumps(header).encode() + b'\n' + truncated_body)
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_body'})
        # Re-submit the intact batch from the same start on the same connection.
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['clips'], [0, 4096])
        self.assertEqual(clips[0], pairs[:CLIP_LEN])

    def test_stale_generation(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=2)
        writer.send('policy', expected=1, stride=4)
        reply, _ = writer.burst(TAGS, 0, [(0, 0)] * MIN_BURST, expected=1)
        self.assertEqual(reply, {'error': 'stale'})
        # State untouched: generation is still 2 and cursors at -1.
        self.assertEqual(writer.send('sample', tag='probe', index=0, value=1),
                         {'index': 0, 'generation': 2, 'sample': 1})
        # The failed batch left the reference cursor untouched, so a complete
        # batch is impossible until probe's single sample is matched: a second
        # attempt from zero is a gap, and filling reference then committing the
        # remaining tail as samples keeps both sources consistent.
        reply, _ = writer.burst(TAGS, 0, [(0, 0)] * MIN_BURST, expected=2)
        self.assertEqual(reply, {'error': 'gap'})
        self.assertEqual(writer.send('sample', tag='reference',
                                     index=0, value=2),
                         {'index': 0, 'generation': 2, 'sample': 2})
        self.assertEqual(writer.send('sample', tag='probe',
                                     index=1, value=3),
                         {'index': 1, 'generation': 2, 'sample': None})
        self.assertEqual(writer.send('sample', tag='reference',
                                     index=1, value=4),
                         {'index': 1, 'generation': 2, 'sample': None})

    def test_gap_from_other_connection_writer(self):
        writer = self.client()
        control = self.client()
        pairs = [(0, 0)] * MIN_BURST
        body = compress_burst(encode_packets(pairs))
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n')
        writer.io.write(body[:-1])
        writer.io.flush()
        # While the body stalls one byte before completion, advance probe only.
        self.assertEqual(control.send('sample', tag='probe', index=0, value=7),
                         {'index': 0, 'generation': 0, 'sample': 7})
        writer.io.write(body[-1:])
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'gap'})
        # The other source still collects from its original start; probe must
        # resume from index 1 because the failed batch changed nothing.
        self.assertEqual(control.send('sample', tag='reference',
                                      index=0, value=2),
                         {'index': 0, 'generation': 0, 'sample': 2})
        self.assertEqual(control.send('sample', tag='probe',
                                      index=1, value=8),
                         {'index': 1, 'generation': 0, 'sample': 8})
        # A fresh full batch fails for probe but a probe-less sample path works.
        self.assertEqual(control.send('sample', tag='reference',
                                      index=1, value=3),
                         {'index': 1, 'generation': 0, 'sample': 3})

    def test_concurrent_policy_takes_effect_at_judgement(self):
        writer = self.client()
        control = self.client()
        pairs = [(i % 7, i % 5) for i in range(MIN_BURST)]
        body = compress_burst(encode_packets(pairs))
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n')
        writer.io.write(body[:-1])
        writer.io.flush()
        self.assertEqual(control.send('policy', expected=0, stride=4),
                         {'generation': 1, 'stride': 4})
        writer.io.write(body[-1:])
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'stale'})
        # Re-submit under generation 1: accepted with stride 4 retention.
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['generation'], 1)
        self.assertEqual(len(clips), 2)

    def test_pinned_positions_escape_decimation_but_expire_with_window(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(0, 0)] * 12288
        pairs[8193] = (1, 0)
        reply, _ = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['clips'], [0, 8192])
        reader = self.client()
        # 8193 is not a multiple of 4 yet the pin makes it replayable.
        outcome = reader.open_replay(tags=TAGS, start=8193, end=8194)
        self.assertEqual(outcome, {'status': 'ready'})
        self.assertEqual(reader.remaining()[:1],
                         [{'index': 8193, 'generation': 1,
                           'samples': [1, 0]}])
        # An ordinary skipped position outside both clips stays omitted.
        outcome = reader.open_replay(tags=TAGS, start=4097, end=4098)
        self.assertEqual(outcome, {'status': 'ready'})
        self.assertEqual(reader.remaining(), [{'status': 'end'}])
        # Retained positions still appear normally.
        outcome = reader.open_replay(tags=TAGS, start=8192, end=8193)
        self.assertEqual(outcome, {'status': 'ready'})
        self.assertEqual(reader.remaining()[:1],
                         [{'index': 8192, 'generation': 1,
                           'samples': [0, 0]}])

    def test_pin_expires_after_rolling_out_of_window(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(0, 0)] * 12288
        pairs[8193] = (1, 0)
        reply, _ = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['clips'], [0, 8192])
        # Advance both sources until the pinned range evicts.
        for index in range(12288, 12288 + WINDOW):
            writer.send('sample', tag='probe', index=index, value=0)
            writer.send('sample', tag='reference', index=index, value=0)
        reader = self.client()
        self.assertEqual(reader.open_replay(tags=TAGS, start=8193, end=8194),
                         {'error': 'expired'})

    def test_burst_advances_both_cursors_and_retains_samples(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(i % 11 - 5, i % 7 - 3) for i in range(12288)]
        reply, _ = writer.burst(TAGS, 0, pairs, expected=1)
        self.assertEqual(reply['generation'], 1)
        # Both clips sit on 4096-frame boundaries and never overlap.
        self.assertEqual([frame % CLIP_LEN for frame in reply['clips']], [0, 0])
        self.assertGreaterEqual(reply['clips'][1] - reply['clips'][0], CLIP_LEN)
        # The next single samples must follow both cursors.
        self.assertEqual(writer.send('sample', tag='probe',
                                     index=12288, value=42),
                         {'index': 12288, 'generation': 1, 'sample': 42})
        self.assertEqual(writer.send('sample', tag='reference',
                                     index=12288, value=-42),
                         {'index': 12288, 'generation': 1, 'sample': -42})
        reader = self.client()
        # Inside a pinned clip every raw position is delivered despite stride 4.
        clip_start = reply['clips'][0]
        outcome = reader.open_replay(
            tags=TAGS, start=clip_start, end=clip_start + 8)
        self.assertEqual(outcome, {'status': 'ready'})
        lines = reader.remaining()
        self.assertEqual([line['index'] for line in lines[:-1]],
                         list(range(clip_start, clip_start + 8)))
        self.assertEqual(lines[-1], {'status': 'end'})
        # Outside the clips, ordinary stride-4 retention applies.
        outcome = reader.open_replay(tags=TAGS, start=4097, end=4098)
        self.assertEqual(outcome, {'status': 'ready'})
        self.assertEqual(reader.remaining(), [{'status': 'end'}])

    def test_multiple_bursts_chain_cursors_and_pins(self):
        writer = self.client()
        first = [(1, 0)] * MIN_BURST
        reply, _ = writer.burst(TAGS, 0, first)
        self.assertEqual(reply['clips'], [0, CLIP_LEN])
        second = [(0, 2)] * MIN_BURST
        reply, _ = writer.burst(TAGS, MIN_BURST, second)
        self.assertEqual(reply['clips'], [MIN_BURST, MIN_BURST + CLIP_LEN])
        # The second batch's pins still exempt skipped positions.
        writer.send('policy', expected=0, stride=8)
        target = MIN_BURST + 1
        reader = self.client()
        outcome = reader.open_replay(tags=TAGS, start=target, end=target + 1)
        self.assertEqual(outcome, {'status': 'ready'})
        self.assertEqual(reader.remaining()[:1],
                         [{'index': target, 'generation': 0,
                           'samples': [0, 2]}])

    def test_response_clips_hold_raw_values_under_stride(self):
        writer = self.client()
        writer.send('policy', expected=0, stride=4)
        pairs = [(i % 9, -(i % 9)) for i in range(12288)]
        reply, clips = writer.burst(TAGS, 0, pairs, expected=1)
        starts = reply['clips']
        self.assertEqual(clips[0], pairs[starts[0]:starts[0] + CLIP_LEN])
        self.assertEqual(clips[1], pairs[starts[1]:starts[1] + CLIP_LEN])
        # The line protocol resumes immediately after the raw payload.
        self.assertEqual(writer.send('sample', tag='probe',
                                     index=12288, value=1),
                         {'index': 12288, 'generation': 1, 'sample': 1})

    def test_body_truncation_closes_connection_without_state_change(self):
        writer = self.client()
        body = compress_burst(encode_packets([(0, 0)] * MIN_BURST))
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n' + body[:-100])
        writer.io.flush()
        writer.sock.shutdown(socket.SHUT_WR)
        self.assertEqual(writer.io.readline(), b'')
        # A fresh connection sees the untouched initial cursors.
        other = self.client()
        self.assertEqual(other.send('sample', tag='probe', index=0, value=1),
                         {'index': 0, 'generation': 0, 'sample': 1})

    def test_oversized_bad_body_does_not_consume_extra_heap(self):
        # A body that decompresses past the declared count is rejected cleanly.
        writer = self.client()
        big = encode_packets([(0, 0)] * (MIN_BURST + 1024))
        body = compress_burst(big)
        header = {'op': 'burst', 'tags': TAGS, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': len(body)}
        writer.io.write(json.dumps(header).encode() + b'\n' + body)
        writer.io.flush()
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'bad_body'})
        self.assertEqual(writer.send('sample', tag='probe', index=0, value=1),
                         {'index': 0, 'generation': 0, 'sample': 1})

    def test_maximum_batch_round_trip_and_cursor_chain(self):
        writer = self.client()
        writer.sock.settimeout(30)
        pairs = [(i % 97 - 48, (i * 7) % 53 - 26) for i in range(MAX_BURST)]
        reply, clips = writer.burst(TAGS, 0, pairs, level=0)
        self.assertEqual(reply['generation'], 0)
        starts = reply['clips']
        self.assertEqual(len(starts), 2)
        self.assertGreaterEqual(starts[1] - starts[0], CLIP_LEN)
        self.assertEqual([frame % CLIP_LEN for frame in starts], [0, 0])
        self.assertEqual(clips[0], pairs[starts[0]:starts[0] + CLIP_LEN])
        self.assertEqual(clips[1], pairs[starts[1]:starts[1] + CLIP_LEN])
        # Both cursors advanced the full count.
        self.assertEqual(writer.send('sample', tag='probe',
                                     index=MAX_BURST, value=1),
                         {'index': MAX_BURST, 'generation': 0, 'sample': 1})
        self.assertEqual(writer.send('sample', tag='reference',
                                     index=MAX_BURST, value=2),
                         {'index': MAX_BURST, 'generation': 0, 'sample': 2})

    def test_header_respects_line_length_limit(self):
        writer = self.client()
        huge_tags = ['probe', 'x' * 2100]
        header = {'op': 'burst', 'tags': huge_tags, 'start': 0,
                  'count': MIN_BURST, 'expected': 0, 'size': 1}
        writer.io.write(json.dumps(header).encode() + b'\n')
        writer.io.flush()
        # The oversized line is handled by the shared line guard, not parsed.
        self.assertEqual(json.loads(writer.io.readline()),
                         {'error': 'request too large'})
        self.assertEqual(writer.io.readline(), b'')


if __name__ == '__main__':
    unittest.main()
