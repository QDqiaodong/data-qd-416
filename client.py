import json
import socket


class Client:
    """One raw JSON-line connection to a sampler server."""

    def __init__(self, address, rcvbuf=None):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if rcvbuf is not None:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.settimeout(3)
        self.sock.connect(address)
        self.io = self.sock.makefile('rwb')

    def send(self, op, **fields):
        self.io.write(json.dumps({'op': op, **fields}).encode() + b'\n')
        self.io.flush()
        return json.loads(self.io.readline())

    def submit(self, requests):
        """Send many JSON objects, then read one reply per request."""
        self.io.write(b''.join(json.dumps(request).encode() + b'\n' for request in requests))
        self.io.flush()
        return [json.loads(self.io.readline()) for _ in requests]

    def line(self):
        raw = self.io.readline()
        return json.loads(raw) if raw else None

    def open_replay(self, **fields):
        """Send a replay and return its first line, usually ``ready``."""
        self.io.write(json.dumps({'op': 'replay', **fields}).encode() + b'\n')
        self.io.flush()
        return self.line()

    def remaining(self):
        """Read replay lines through the terminating ``end`` marker."""
        lines = []
        while True:
            line = self.line()
            if line is None:
                return lines
            lines.append(line)
            if line == {'status': 'end'}:
                return lines

    def close(self):
        try:
            self.io.close()
        finally:
            self.sock.close()
