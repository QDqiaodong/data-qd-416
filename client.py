import json
import socket
import struct
import zlib

CLIP_LEN = 4096
CLIP_BYTES = 2 * CLIP_LEN * 4


def encode_packets(pairs):
    """Encode (left, right) pairs into the burst packet layout.

    Runs of identical pairs become high-bit repeat packets; everything else is
    grouped into full 128-pair literal packets.
    """
    body = bytearray()
    index = 0
    total = len(pairs)
    while index < total:
        pair = pairs[index]
        run = 1
        while index + run < total and pairs[index + run] == pair and run < 128:
            run += 1
        if run > 1:
            body.append(0x80 | (run - 1))
            body += struct.pack('<hh', *pair)
            index += run
        else:
            end = min(index + 128, total)
            body.append((end - index) - 1)
            for left, right in pairs[index:end]:
                body += struct.pack('<hh', left, right)
            index = end
    return bytes(body)


def compress_burst(packets, wbits=15, level=6):
    compressor = zlib.compressobj(level=level, wbits=wbits)
    return compressor.compress(packets) + compressor.flush()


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

    def burst(self, tags, start, pairs, expected=0, bad_body_size=None,
              level=6):
        """Submit a burst and return (reply dict, clip pairs or None).

        A successful reply is the JSON header followed by exactly two clips of
        4096 uncompressed pairs each, read fully before the connection returns
        to line-oriented use.
        """
        body = compress_burst(encode_packets(pairs), level=level)
        if bad_body_size is not None:
            body = body[:bad_body_size]
        header = {'op': 'burst', 'tags': tags, 'start': start,
                  'count': len(pairs), 'expected': expected, 'size': len(body)}
        self.io.write(json.dumps(header).encode() + b'\n')
        self.io.write(body)
        self.io.flush()
        reply = json.loads(self.io.readline())
        if reply.get('error'):
            return reply, None
        raw = self.io.read(CLIP_BYTES)
        assert len(raw) == CLIP_BYTES, len(raw)
        clips = [
            [struct.unpack('<hh', raw[offset:offset + 4])
             for offset in range(half * CLIP_LEN * 4,
                                (half + 1) * CLIP_LEN * 4, 4)]
            for half in range(2)
        ]
        return reply, clips

    def burst_pause_before_last_byte(self, tags, start, pairs, expected=0,
                                     level=6):
        """Send a burst body except its final byte; return the pending byte."""
        body = compress_burst(encode_packets(pairs), level=level)
        header = {'op': 'burst', 'tags': tags, 'start': start,
                  'count': len(pairs), 'expected': expected, 'size': len(body)}
        self.io.write(json.dumps(header).encode() + b'\n')
        self.io.write(body[:-1])
        self.io.flush()
        return body[-1:]

    def finish_paused_burst(self, last_byte):
        """Deliver the withheld final byte and read the burst reply."""
        self.io.write(last_byte)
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
