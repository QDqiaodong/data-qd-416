"""Live TCP telemetry decimation with stable source coordinates."""
import argparse
import json
import socketserver
from threading import Lock


class Sampler:
    def __init__(self, tags):
        self.last = dict.fromkeys(tags, -1)
        self.generation = 0
        self.stride = 1
        self.lock = Lock()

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
            self.last[tag] = index
            return {'index': index, 'generation': self.generation,
                    'sample': value if index % self.stride == 0 else None}


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        while raw := self.rfile.readline(2049):
            if len(raw) > 2048 or not raw.endswith(b'\n'):
                self.reply({'error': 'request too large'})
                return
            try:
                result = self.server.sampler.apply(json.loads(raw))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, data):
        self.wfile.write(json.dumps(data).encode() + b'\n')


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
