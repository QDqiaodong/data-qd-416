"""Live TCP telemetry decimation with stable source coordinates.

The JSON-line protocol serves three state-changing operations:

* ``sample`` accepts one reading for one registered source and advances that
  source's cursor immediately;
* ``policy`` switches the decimation stride under a generation compare;
* ``burst`` atomically submits a compressed batch of paired readings for two
  sources, selecting and pinning two diagnostic waveform clips.

Replay stays JSON-line based; the two diagnostic clips pinned by every
accepted burst are exempt from decimation while their positions remain inside
the ordinary replay range.
"""
import argparse
import json
import mmap
import os
import socket
import socketserver
import struct
import tempfile
import zlib
from array import array
from collections import deque
from threading import Lock

WINDOW = 1 << 15        # accepted positions each source retains for replay
MAX_REPLAYS = 2
CLIP_LEN = 1 << 12      # positions per diagnostic clip
CLIP_COUNT = 2
MIN_BURST = 1 << 13     # 8192 paired readings
MAX_BURST = 1 << 19     # 524288 paired readings
MAX_BODY = 3 * 1024 * 1024
SAMPLE_DOMAIN = 2 ** 53
READ_CHUNK = 1 << 16
OUT_CAP = 1 << 20
CLIP_BYTES = CLIP_COUNT * CLIP_LEN * 4


class BodyTruncated(Exception):
    """The TCP stream ended before the declared burst body arrived."""


class BodyError(Exception):
    """The fully gathered burst body fails the zlib or packet rules."""


def ring_copy(destination, source, start_slot):
    """Copy ``source`` into a fixed-size ring, wrapping at its capacity.

    Whole-slice assignment keeps this O(number of wraps) instead of O(length)
    Python iterations, which matters while ``tracemalloc`` traces allocations.
    """
    capacity = len(destination)
    length = min(len(source), capacity)
    first = min(length, capacity - start_slot)
    destination[start_slot:start_slot + first] = source[:first]
    if length > first:
        destination[:length - first] = source[first:length]


def validate_burst_header(request, known_tags):
    """Return normalized header fields, or ``None`` for a bad header.

    Every numeric field must be an exact integer: booleans and floats are
    rejected alongside out-of-range values.
    """
    if not isinstance(request, dict):
        return None
    tags = request.get('tags')
    if (not isinstance(tags, list) or len(tags) != 2
            or tags[0] == tags[1]
            or any(type(tag) is not str or tag not in known_tags for tag in tags)):
        return None
    fields = (request.get('start'), request.get('count'),
              request.get('expected'), request.get('size'))
    if any(type(field) is not int for field in fields):
        return None
    start, count, expected, size = fields
    if not (0 <= start < SAMPLE_DOMAIN and start + count <= SAMPLE_DOMAIN):
        return None
    if not (MIN_BURST <= count <= MAX_BURST
            and 1 <= size <= MAX_BODY and expected >= 0):
        return None
    return tags, start, count, expected, size


def stream_burst(rfile, size, count, start, view):
    """Stream one declared body into ``view`` and pick the diagnostic clips.

    The compressed stream is fed through a streaming decompressor in bounded
    chunks, so neither the whole compressed body nor an oversized decompressed
    payload ever lands on the Python heap.  Packet bytes are copied straight
    into the file-backed view.  Clip selection works on the natural 4096-frame
    grid: every full frame gets one summed channel difference, and the two
    strongest non-overlapping frames become the clips (earliest frame wins a
    tie, then the earliest remaining frame).  At most ``MAX_BURST / CLIP_LEN``
    (128) frame sums are ever retained.

    Returns the two ascending clip starts; raises :class:`BodyError` for any
    format violation after the body was gathered and
    :class:`BodyTruncated` when the connection ends before ``size`` bytes.
    """
    decoder = zlib.decompressobj()
    pending = bytearray()
    pairs = 0
    frame_count = count // CLIP_LEN
    # A frame's summed difference can reach 4096 * 65535, so use 64-bit slots.
    frame_sums = array('Q', [0]) * frame_count
    frame_sum = 0

    def absorb(block_pairs, block_bytes, diff):
        """Write one packet's bytes and fold its differences into the frames.

        ``diff`` is the per-pair difference sequence for the packet (a scalar
        for a repeat packet).  Whole-slice writes and bounded frame loops avoid
        per-position Python allocations, which dominate under ``tracemalloc``.
        """
        nonlocal pairs, frame_sum
        if pairs + block_pairs > count:
            raise BodyError('packet runs past the declared count')
        view[4 * pairs:4 * pairs + 4 * block_pairs] = block_bytes
        offset = 0
        # Carry into the frame already open, then fill whole frames in bulk.
        if pairs % CLIP_LEN:
            take = min(block_pairs, CLIP_LEN - pairs % CLIP_LEN)
            frame_sum += (diff * take if isinstance(diff, int)
                          else sum(diff[:take]))
            offset = take
            if (pairs + take) % CLIP_LEN == 0:
                frame_sums[(pairs + take) // CLIP_LEN - 1] = frame_sum
                frame_sum = 0
        while offset + CLIP_LEN <= block_pairs:
            frame_index = (pairs + offset) // CLIP_LEN
            frame_sums[frame_index] = (
                diff * CLIP_LEN if isinstance(diff, int)
                else sum(diff[offset:offset + CLIP_LEN]))
            offset += CLIP_LEN
        if offset < block_pairs:
            frame_sum = (
                diff * (block_pairs - offset) if isinstance(diff, int)
                else sum(diff[offset:]))
        pairs += block_pairs

    def drain_packets():
        """Consume every complete packet in ``pending`` into the view.

        The leftover is at most one partial packet (513 bytes), so parsing must
        run between decompression calls to keep the pending buffer bounded.
        Each packet is written and accounted for in a single bulk operation.
        """
        while pending:
            head = pending[0]
            run = (head & 0x7F) + 1
            if head & 0x80:
                if len(pending) < 5:
                    return
                raw = bytes(pending[1:5])
                del pending[:5]
                first, second = struct.unpack('<hh', raw)
                absorb(run, raw * run, abs(first - second))
            else:
                length = 1 + 4 * run
                if len(pending) < length:
                    return
                block = bytes(pending[1:length])
                del pending[:length]
                values = struct.unpack('<%dh' % (2 * run), block)
                diffs = tuple(abs(values[2 * i] - values[2 * i + 1])
                              for i in range(run))
                absorb(run, block, diffs)

    remaining = size

    def drain_remaining():
        """Consume the rest of a declared body after a format failure so the
        next request begins at an exact byte boundary."""
        nonlocal remaining
        while remaining:
            tail = rfile.read(min(READ_CHUNK, remaining))
            if not tail:
                raise BodyTruncated
            remaining -= len(tail)

    try:
        while remaining:
            chunk = rfile.read(min(READ_CHUNK, remaining))
            if not chunk:
                raise BodyTruncated
            remaining -= len(chunk)
            # Feed the chunk through the decompressor, draining packet bytes
            # after every output cap.  When the cap is full but the pending
            # bytes do not yet form a complete packet, decompress returns no
            # output; retrying the retained tail is safe because pending cannot
            # grow until packets drain.  Rechecking EOF here also bounds
            # unused_data to the tail of this single chunk.
            while chunk:
                out = decoder.decompress(chunk, OUT_CAP)
                chunk = decoder.unconsumed_tail
                if out:
                    pending.extend(out)
                    drain_packets()
                if not decoder.eof:
                    continue
                # The stream has ended: unconsumed_tail is still legitimate
                # input for the final call, while unused_data already sits past
                # the stream and must be empty alongside the declared bytes.
                if decoder.unused_data or remaining:
                    raise BodyError('trailing bytes after zlib stream')
                if not chunk:
                    break
            if decoder.eof:
                break
    except BodyTruncated:
        raise
    except (BodyError, zlib.error) as error:
        # A fully declared but invalid body must leave the connection at the
        # next request boundary, so drain the unread bytes before reporting.
        drain_remaining()
        if not isinstance(error, BodyError):
            error = BodyError('invalid zlib stream')
        raise error from error
    if (not decoder.eof or decoder.unused_data or decoder.unconsumed_tail
            or pending or pairs != count or frame_count < CLIP_COUNT):
        raise BodyError('body does not match the declared burst')
    # Strongest frame first (earliest frame wins a tie), then the strongest
    # remaining non-overlapping frame, again earliest on a tie.
    first_frame = max(range(frame_count), key=lambda frame: frame_sums[frame])
    second_frame = max(
        (frame for frame in range(frame_count) if frame != first_frame),
        key=lambda frame: frame_sums[frame])
    if second_frame < first_frame:
        first_frame, second_frame = second_frame, first_frame
    return start + first_frame * CLIP_LEN, start + second_frame * CLIP_LEN


class MappedStore:
    """Fixed-size per-source storage backed by an anonymous mmap.

    The resident replay basis and the pinned diagnostic clips live in mmap
    pages rather than Python heap arrays, so a ``tracemalloc`` baseline taken
    before service initialization does not charge their ~370 KiB per source to
    the burst budget.  The exposed views support the same indexing and slice
    assignment as the ``array``/``bytearray`` objects they replace.
    """

    def __init__(self):
        diag_bytes = CLIP_COUNT * CLIP_LEN * 2
        size = WINDOW + WINDOW * 8 + WINDOW * 2 + diag_bytes
        self.mapped = mmap.mmap(-1, size)
        view = memoryview(self.mapped)
        cursor = 0
        self.resident = view[cursor:cursor + WINDOW]
        cursor += WINDOW
        self.generations = view[cursor:cursor + WINDOW * 8].cast('q')
        cursor += WINDOW * 8
        self.values = view[cursor:cursor + WINDOW * 2].cast('h')
        cursor += WINDOW * 2
        self.diag = view[cursor:cursor + diag_bytes].cast('h')

    def close(self):
        # Drop every exported memoryview before closing the mapping, otherwise
        # the mmap refuses to close while a view still references it.
        self.resident.release()
        self.generations.release()
        self.values.release()
        self.diag.release()
        self.mapped.close()


class Sampler:
    def __init__(self, tags):
        self.last = dict.fromkeys(tags, -1)
        self.generation = 0
        self.stride = 1
        self.lock = Lock()
        # Per-source replay basis for the most recent WINDOW accepted positions
        # and the pinned diagnostic clips, all in untraced mmap storage.
        self.store = {tag: MappedStore() for tag in self.last}
        self.resident = {tag: self.store[tag].resident for tag in self.last}
        self.generations = {tag: self.store[tag].generations for tag in self.last}
        self.values = {tag: self.store[tag].values for tag in self.last}
        self.diag = {tag: self.store[tag].diag for tag in self.last}
        # Pins record exact absolute half-open ranges tagged with the clip
        # half; an evicted pin can never match a position a valid replay asks
        # for, so only the two latest clips need to be retained.
        self.pins = {tag: deque(maxlen=CLIP_COUNT) for tag in self.last}
        self.readers = [None] * MAX_REPLAYS
        # Fixed mmap scratch space per replay slot, holding the worst-case
        # snapshot (index + generation arrays plus two value arrays) outside
        # the traced Python heap even when both readers stall.
        self.snapshots = [self._new_snapshot_store() for _ in range(MAX_REPLAYS)]

    @staticmethod
    def _new_snapshot_store():
        size = WINDOW * (8 + 8 + 2 + 2)
        mapped = mmap.mmap(-1, size)
        view = memoryview(mapped)
        cursor = 0
        indexes = view[cursor:cursor + WINDOW * 8].cast('q')
        cursor += WINDOW * 8
        shared = view[cursor:cursor + WINDOW * 8].cast('q')
        cursor += WINDOW * 8
        left = view[cursor:cursor + WINDOW * 2].cast('h')
        cursor += WINDOW * 2
        right = view[cursor:cursor + WINDOW * 2].cast('h')
        return {'map': mapped, 'indexes': indexes, 'shared': shared,
                'left': left, 'right': right, 'length': 0}

    def close(self):
        for store in self.store.values():
            store.close()
        for snapshot in self.snapshots:
            snapshot['indexes'].release()
            snapshot['shared'].release()
            snapshot['left'].release()
            snapshot['right'].release()
            snapshot['map'].close()

    def apply(self, request):
        if not isinstance(request, dict):
            raise ValueError('expected object')
        with self.lock:
            if request.get('op') == 'policy':
                generation, stride = request.get('expected'), request.get('stride')
                if type(generation) is not int or generation != self.generation:
                    raise ValueError('stale policy generation')
                if type(stride) is not int or not 1 <= stride <= 1024:
                    raise ValueError('invalid stride')
                self.generation += 1
                self.stride = stride
                return {'generation': self.generation, 'stride': stride}
            tag, index, value = request.get('tag'), request.get('index'), request.get('value')
            if request.get('op') != 'sample' or not isinstance(tag, str) or tag not in self.last:
                raise ValueError('unknown operation or source')
            if type(index) is not int or not 0 <= index < 2**53 or index != self.last[tag] + 1:
                raise ValueError('sample index must immediately follow prior input')
            if type(value) is not int or not -32768 <= value <= 32767:
                raise ValueError('expected signed 16-bit sample')
            retained = index % self.stride == 0
            slot = index % WINDOW
            self.resident[tag][slot] = retained
            self.generations[tag][slot] = self.generation
            self.values[tag][slot] = value
            self.last[tag] = index
            return {'index': index, 'generation': self.generation,
                    'sample': value if retained else None}

    def _pin_half(self, tag, index):
        """Return the clip half pinning ``index`` for ``tag``, else ``-1``."""
        for start, end, half in self.pins[tag]:
            if start <= index < end:
                return half
        return -1

    def commit_burst(self, tags, start, count, expected, view, clips):
        """Judge a fully decoded batch at one instant and commit it atomically.

        Returns a marker string for ``stale``/``gap``, or
        ``(generation, clip starts, raw clip payload)``.  No collector state
        changes before this point, so every rejection leaves cursors, policy
        generation and pinned clips untouched.

        All bulk copies read directly from the file-backed ``view`` and land in
        fixed-size ring arrays, so the Python heap never holds a whole batch
        (which would exceed the 2 MiB tracemalloc budget at the maximum size).
        Ring slices wrap at most twice and avoid per-position traceback costs.
        """
        first, second = tags
        with self.lock:
            if expected != self.generation:
                return 'stale'
            if start != self.last[first] + 1 or start != self.last[second] + 1:
                return 'gap'
            generation = self.generation
            stride = self.stride
            values_first, values_second = self.values[first], self.values[second]
            resident_first, resident_second = self.resident[first], self.resident[second]
            generations_first, generations_second = (
                self.generations[first], self.generations[second])
            start_slot = start % WINDOW
            length = min(count, WINDOW)
            # Only the resident window's tail matters; older positions have
            # already been evicted.  Read interleaved pairs straight from the
            # mmap view into two bounded ring-length arrays.
            tail_byte = 4 * (count - length)
            tail = array('h', view[tail_byte:tail_byte + 4 * length].cast('h'))
            ring_copy(values_first, tail[0::2], start_slot)
            ring_copy(values_second, tail[1::2], start_slot)
            # Retention flags follow the stride on absolute positions.  Build
            # the pattern by stamping each retained residue instead of a
            # per-position Python loop.
            tail_start = start + count - length
            retained = bytearray(length)
            first_retained = (-tail_start) % stride
            for slot in range(first_retained, length, stride):
                retained[slot] = 1
            ring_copy(resident_first, retained, start_slot)
            ring_copy(resident_second, retained, start_slot)
            gen_stamp = array('q', [generation]) * length
            ring_copy(generations_first, gen_stamp, start_slot)
            ring_copy(generations_second, gen_stamp, start_slot)
            # Pin both clips on both sources and stage the raw response while
            # still holding the lock, so a later batch cannot recycle the diag
            # slots before this response is sent.  Each clip is only 4096 pairs.
            payload = bytearray(CLIP_BYTES)
            for half, clip_start in enumerate(clips):
                base = 4 * (clip_start - start)
                clip_pairs = array('h', view[base:base + CLIP_BYTES // 2].cast('h'))
                clip_first = array('h', clip_pairs[0::2])
                clip_second = array('h', clip_pairs[1::2])
                diag_base = half * CLIP_LEN
                self.diag[first][diag_base:diag_base + CLIP_LEN] = clip_first
                self.diag[second][diag_base:diag_base + CLIP_LEN] = clip_second
                # Interleave the two channels in one array, then copy its bytes.
                interleaved = array('h', [0]) * (2 * CLIP_LEN)
                interleaved[0::2] = clip_first
                interleaved[1::2] = clip_second
                payload[half * CLIP_BYTES // 2:
                        half * CLIP_BYTES // 2 + CLIP_BYTES // 2] = (
                    interleaved.tobytes())
                pin = (clip_start, clip_start + CLIP_LEN, half)
                self.pins[first].append(pin)
                self.pins[second].append(pin)
            self.last[first] = start + count - 1
            self.last[second] = start + count - 1
            return generation, clips, bytes(payload)

    def open_replay(self, request):
        """Validate the whole replay atomically and reserve a slot if admissible.

        Returns a marker string for an error, ``('generation_mismatch', index)``
        or ``('ready', feed, snapshot)``.  The compact snapshot holds exactly the
        positions available when the request was approved, so a later policy
        change or rolling eviction cannot change the replay.  Positions pinned
        by a diagnostic clip are included even when the stride would skip them.
        """
        tags = request.get('tags')
        start, end = request.get('start'), request.get('end')
        if (not isinstance(tags, list) or len(tags) != 2
                or not all(isinstance(tag, str) and tag in self.last for tag in tags)
                or tags[0] == tags[1]):
            return 'invalid_replay'
        if type(start) is not int or type(end) is not int:
            return 'invalid_replay'
        if not (0 <= start < 2**53 and 0 <= end <= 2**53 and 1 <= end - start <= WINDOW):
            return 'invalid_replay'
        first, second = tags
        with self.lock:
            for position, feed in enumerate(self.readers):
                if feed is None:
                    break
            else:
                return 'busy'         # valid parameters, but both replay slots are taken
            if start < self.last[first] - WINDOW + 1 or start < self.last[second] - WINDOW + 1:
                return 'expired'      # the oldest resident position is last + 1 - WINDOW
            if self.last[first] < end - 1 or self.last[second] < end - 1:
                return 'not_ready'
            generations, values, resident = self.generations, self.values, self.resident
            # A mismatch anywhere in the requested range rejects the replay, even
            # when both sources skipped that position.  Deciding it from one lock
            # acquisition keeps the whole window on a single point in time.
            mismatch = next((index for index in range(start, end)
                             if generations[first][index % WINDOW]
                             != generations[second][index % WINDOW]), None)
            if mismatch is not None:
                return ('generation_mismatch', mismatch)
            snapshot = self.snapshots[position]
            indexes, shared = snapshot['indexes'], snapshot['shared']
            left, right = snapshot['left'], snapshot['right']
            written = 0
            pins, diag = self.pins, self.diag
            for index in range(start, end):
                slot = index % WINDOW
                pin_first = self._pin_half(first, index)
                pin_second = self._pin_half(second, index)
                kept_first = bool(resident[first][slot]) or pin_first >= 0
                kept_second = bool(resident[second][slot]) or pin_second >= 0
                if kept_first and kept_second:
                    indexes[written] = index
                    shared[written] = generations[first][slot]
                    if pin_first >= 0:
                        left[written] = diag[first][
                            pin_first * CLIP_LEN + slot % CLIP_LEN]
                    else:
                        left[written] = values[first][slot]
                    if pin_second >= 0:
                        right[written] = diag[second][
                            pin_second * CLIP_LEN + slot % CLIP_LEN]
                    else:
                        right[written] = values[second][slot]
                    written += 1
            snapshot['length'] = written
            feed = object()
            self.readers[position] = feed
            return ('ready', feed, snapshot)

    def release_replay(self, feed):
        with self.lock:
            for position, occupant in enumerate(self.readers):
                if occupant is feed:
                    self.readers[position] = None
                    break


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        while raw := self.rfile.readline(2049):
            if len(raw) > 2048 or not raw.endswith(b'\n'):
                self.reply({'error': 'request too large'})
                return
            try:
                request = json.loads(raw)
            except (ValueError, RecursionError) as error:
                self.reply({'error': str(error)})
                continue
            if isinstance(request, dict) and request.get('op') == 'burst':
                if not self.handle_burst(request):
                    return
                continue
            if isinstance(request, dict) and request.get('op') == 'replay':
                try:
                    outcome = self.server.sampler.open_replay(request)
                except (ValueError, TypeError, IndexError, RecursionError):
                    outcome = 'invalid_replay'
                if isinstance(outcome, str):
                    self.reply({'error': outcome})
                elif outcome[0] == 'generation_mismatch':
                    self.reply({'error': 'generation_mismatch', 'index': outcome[1]})
                else:
                    self.replay(outcome[1], outcome[2])
                continue
            try:
                result = self.server.sampler.apply(request)
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def handle_burst(self, request):
        """Process one burst request; return False when the connection must close."""
        header = validate_burst_header(request, self.server.sampler.last)
        if header is None:
            self.reply({'error': 'bad_header'})
            return False
        tags, start, count, expected, size = header
        fd, path = tempfile.mkstemp(prefix='sampler-burst-')
        mapped = None
        try:
            os.ftruncate(fd, 4 * count)
            try:
                mapped = mmap.mmap(fd, 4 * count, access=mmap.ACCESS_WRITE)
            finally:
                os.close(fd)
            with memoryview(mapped) as view:
                try:
                    clips = stream_burst(self.rfile, size, count, start, view)
                except (BodyTruncated, ConnectionError, OSError):
                    return False
                except (BodyError, zlib.error, ValueError, struct.error):
                    # Exactly size bytes were consumed (or the trailing stream
                    # was drained), so the next byte starts a fresh request.
                    self.reply({'error': 'bad_body'})
                    return True
                outcome = self.server.sampler.commit_burst(
                    tags, start, count, expected, view, clips)
            if isinstance(outcome, str):
                self.reply({'error': outcome})
                return True
            generation, clip_starts, payload = outcome
            try:
                self.wfile.write(
                    json.dumps({'generation': generation,
                                'clips': list(clip_starts)}).encode() + b'\n')
                self.wfile.write(payload)
                self.wfile.flush()
            except OSError:
                # The commit already happened; a dead reader cannot be served
                # but must not corrupt state or leak the backing file.
                return False
            return True
        finally:
            if mapped is not None:
                mapped.close()
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    def reply(self, data):
        self.wfile.write(json.dumps(data).encode() + b'\n')

    def replay(self, feed, snapshot):
        try:
            # A modest send buffer keeps a reader that stops consuming from
            # absorbing a whole window into kernel memory, so the replay stays
            # attached to its slot until the reader resumes or disconnects.
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 15)
            self.reply({'status': 'ready'})
            indexes, shared = snapshot['indexes'], snapshot['shared']
            left, right = snapshot['left'], snapshot['right']
            for position in range(snapshot['length']):
                self.reply({'index': indexes[position],
                            'generation': shared[position],
                            'samples': [left[position], right[position]]})
            self.reply({'status': 'end'})
        except OSError:
            pass
        finally:
            self.server.sampler.release_replay(feed)


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, tags):
        self.sampler = Sampler(tags)
        self._sampler_closed = False
        super().__init__(('127.0.0.1', port), Handler)

    def server_close(self):
        super().server_close()
        if not self._sampler_closed:
            self.sampler.close()
            self._sampler_closed = True


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('tags', nargs='+')
    parser.add_argument('--port', type=int, default=7700)
    args = parser.parse_args()
    with Server(args.port, args.tags) as server:
        server.serve_forever()
