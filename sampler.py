"""Live TCP telemetry decimation with stable source coordinates."""
import argparse
import json
import socket
import socketserver
from array import array
from threading import Lock

WINDOW = 1 << 15        # accepted positions each source retains for replay
MAX_REPLAYS = 2


class Sampler:
    def __init__(self, tags):
        self.last = dict.fromkeys(tags, -1)
        self.generation = 0
        self.stride = 1
        self.lock = Lock()
        # Per-source replay basis for the most recent WINDOW accepted positions:
        # whether it was retained, its acceptance generation and original value.
        self.resident = {tag: bytearray(WINDOW) for tag in self.last}
        self.generations = {tag: array('q', [0]) * WINDOW for tag in self.last}
        self.values = {tag: array('h', [0]) * WINDOW for tag in self.last}
        self.readers = [None] * MAX_REPLAYS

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

    def open_replay(self, request):
        """Validate the whole replay atomically and reserve a slot if admissible.

        Returns a marker string for an error, ``('generation_mismatch', index)``
        or ``('ready', feed, snapshot)``.  The compact snapshot holds exactly the
        positions both sources retained when the request was approved, so a
        later policy change or rolling eviction cannot change the replay.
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
            indexes, shared = array('q'), array('q')
            left, right = array('h'), array('h')
            for index in range(start, end):
                slot = index % WINDOW
                if resident[first][slot] and resident[second][slot]:
                    indexes.append(index)
                    shared.append(generations[first][slot])
                    left.append(values[first][slot])
                    right.append(values[second][slot])
            feed = object()
            self.readers[position] = feed
            return ('ready', feed, (indexes, shared, left, right))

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

    def reply(self, data):
        self.wfile.write(json.dumps(data).encode() + b'\n')

    def replay(self, feed, snapshot):
        try:
            # A modest send buffer keeps a reader that stops consuming from
            # absorbing a whole window into kernel memory, so the replay stays
            # attached to its slot until the reader resumes or disconnects.
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 15)
            self.reply({'status': 'ready'})
            indexes, shared, left, right = snapshot
            for index, generation, first, second in zip(indexes, shared, left, right):
                self.reply({'index': index, 'generation': generation,
                            'samples': [first, second]})
            self.reply({'status': 'end'})
        except OSError:
            pass
        finally:
            self.server.sampler.release_replay(feed)


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, tags):
        self.sampler = Sampler(tags)
        super().__init__(('127.0.0.1', port), Handler)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('tags', nargs='+')
    parser.add_argument('--port', type=int, default=7700)
    args = parser.parse_args()
    with Server(args.port, args.tags) as server:
        server.serve_forever()
