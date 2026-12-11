from contextlib import contextmanager
import json
import socket
from threading import Thread
from sampler import Server


@contextmanager
def connected():
    with Server(0, ['probe', 'reference']) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            with socket.create_connection(server.server_address, timeout=3) as sock, sock.makefile('rwb') as io:
                def send(op, **fields):
                    io.write(json.dumps({'op': op, **fields}).encode() + b'\n')
                    io.flush()
                    return json.loads(io.readline())
                yield send
        finally:
            server.shutdown()
            thread.join()


def sample(send, index, tag='probe'):
    return send('sample', tag=tag, index=index, value=10 + index)


def main():
    with connected() as send:
        assert sample(send, 0)['sample'] == 10
        assert send('policy', expected=0, stride=2) == {'generation': 1, 'stride': 2}
        assert 'error' in sample(send, 2)
        assert sample(send, 1) == {'index': 1, 'generation': 1, 'sample': None}
        assert sample(send, 2) == {'index': 2, 'generation': 1, 'sample': 12}
        print('Same TCP connection: retained 0, rejected a gap, then skipped 1 and retained 2 under generation 1')


if __name__ == '__main__':
    main()
