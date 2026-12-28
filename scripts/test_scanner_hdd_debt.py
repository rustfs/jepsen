"""Run with python3 scripts/test_scanner_hdd_debt.py."""
import contextlib
import gzip
import http.client
import importlib.util
import io
import json
from pathlib import Path
import struct
import threading
import unittest

spec = importlib.util.spec_from_file_location(
    "receiver", Path(__file__).with_name("scanner-hdd-debt.py"))
receiver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(receiver)


def varint(value):
    if value < 128:
        return bytes([value])
    return bytes([value % 128 + 128]) + varint(value // 128)


def message(key, data):
    return varint(key * 8 + 2) + varint(len(data)) + data


def label(key, value):
    return message(7, message(1, key) + message(2, message(1, value)))


def fixture(value, name=receiver.NAME, flags=0, kind=5):
    point = (label(b"pool", b"0") + label(b"set", b"0")
             + b"\x19" + struct.pack("<Q", 101)
             + b"\x21" + struct.pack("<d", value)
             + b"\x40" + varint(flags))
    metric = message(1, name) + message(kind, message(1, point))
    return message(1, message(2, message(2, metric)))


class ScannerGaugeTest(unittest.TestCase):
    def test_only_recorded_gauges(self):
        for other in (fixture(0, name=receiver.NAME + b"_other"),
                      fixture(0, flags=1), fixture(0, kind=7)):
            self.assertEqual([], list(receiver.samples(other)))
        rows = list(receiver.samples(fixture(2) + fixture(0)))
        self.assertEqual([2, 0], [r["value"] for r in rows])
        self.assertEqual(("0", "0", 101), (rows[0]["pool"], rows[0]["set"], rows[0]["point_ns"]))

    def test_gzip_http(self):
        output = io.StringIO()
        receiver.seen.clear()
        with contextlib.redirect_stdout(output), receiver.ThreadingHTTPServer(
                ("127.0.0.1", 0), receiver.Receiver) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            client = http.client.HTTPConnection(*server.server_address, timeout=3)
            try:
                for request in (fixture(0, name=b"unrelated"), fixture(1)):
                    client.request("POST", "/v1/metrics", gzip.compress(request),
                                   {"Content-Encoding": "gzip", "Content-Type": "application/x-protobuf"})
                    response = client.getresponse()
                    self.assertEqual(200, response.status)
                    self.assertEqual(b"", response.read())
            finally:
                client.close()
                server.shutdown()
                thread.join()
        first, sample = map(json.loads, output.getvalue().splitlines())
        self.assertEqual("first-metrics-request", first["event"])
        self.assertNotIn("value", first)
        self.assertEqual("127.0.0.1", sample["ip"])
        self.assertEqual(receiver.NAME.decode(), sample["metric"])
        self.assertEqual(1, sample["value"])
        self.assertGreater(sample["received_ns"], sample["point_ns"])


if __name__ == "__main__":
    unittest.main()
