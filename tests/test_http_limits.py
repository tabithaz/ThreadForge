import socket
import threading
import time
import unittest
from urllib.request import urlopen
from urllib.error import HTTPError
from threadforge.controller import Server
from threadforge.core import Scheduler


class ConnectionLimitTests(unittest.TestCase):
    def test_slow_connection_cannot_exhaust_unbounded_threads(self):
        with Server(("127.0.0.1", 0), Scheduler(), max_connections=1, socket_timeout=0.3) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f"http://127.0.0.1:{server.server_port}/health"
            with socket.create_connection(server.server_address, timeout=1) as slow:
                slow.sendall(b"GET /health HTTP/1.1\r\n")
                deadline = time.monotonic() + 1
                while server._slots._value != 0 and time.monotonic() < deadline:
                    time.sleep(0.01)
                with self.assertRaises(HTTPError) as error:
                    urlopen(url, timeout=1)
                self.assertEqual(error.exception.code, 503)
                time.sleep(0.4)
                with urlopen(url, timeout=1) as response:
                    self.assertEqual(response.status, 200)
            server.shutdown()
            thread.join(timeout=2)
