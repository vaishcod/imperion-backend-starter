"""Redis-compatible TCP server for running Imperion without Docker or a Redis install.

Backed by fakeredis (in-memory, data is lost on exit). Good enough for the
Celery broker/result backend, worker control pings and the DLQ list.
Usage: python scripts/fake_redis_server.py [port]

Windows note: fakeredis makes client sockets non-blocking with fcntl, which
does not exist on Windows. A blocking socket stalls the handler in readline()
so pub/sub messages (used by Celery's control.ping / health checks) are never
pushed. We set the socket non-blocking with the portable socket API instead.
"""
import sys

from fakeredis import TcpFakeServer
from fakeredis._clients import _tcp_server


class _PortableNonBlockingHandler(_tcp_server.TCPFakeRequestHandler):
    def setup(self) -> None:
        super().setup()
        if not _tcp_server.HAS_FCNTL:
            self.connection.setblocking(False)


class _NonBlockingReader:
    """Treat 'no data yet' on a non-blocking socket as an empty read."""

    def __init__(self, raw):
        self._raw = raw

    def readline(self, *args):
        try:
            return self._raw.readline(*args) or b""
        except BlockingIOError:
            return b""

    def __getattr__(self, name):
        return getattr(self._raw, name)


_orig_setup = _PortableNonBlockingHandler.setup


def _setup(self) -> None:
    _orig_setup(self)
    if not _tcp_server.HAS_FCNTL:
        self.rfile = _NonBlockingReader(self.rfile)


_PortableNonBlockingHandler.setup = _setup


class PortableTcpFakeServer(TcpFakeServer):
    def __init__(self, server_address, *args, **kwargs):
        super().__init__(server_address, *args, **kwargs)
        self.RequestHandlerClass = _PortableNonBlockingHandler


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6379
    server = PortableTcpFakeServer(("127.0.0.1", port), server_type="redis")
    print(f"fakeredis listening on 127.0.0.1:{port}", flush=True)
    server.serve_forever()
