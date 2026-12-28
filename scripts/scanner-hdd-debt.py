"""Write the scanner's OTLP failure-debt gauge to JSONL for the Jepsen controller.

Run with Python 3.8+ and redirect stdout to --scanner-hdd-debt-log. Accept
OTLP/HTTP protobuf metrics on /v1/metrics, including RustFS's gzip encoding.
Only the gauge is retained. A first request is an event, never a zero reading.
"""
import argparse
import gzip
import json
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NAME = b"rustfs_scanner_bucket_failure_debt"
started = time.monotonic()
seen = set()
lock = threading.Lock()


def varint(buf, offset):
    value = 0
    for shift in range(0, 70, 7):
        byte = buf[offset]
        offset += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, offset
    raise ValueError("invalid varint")


def fields(buf):
    i = 0
    while i < len(buf):
        tag, i = varint(buf, i)
        wire = tag & 7
        if wire == 0:
            value, i = varint(buf, i)
        else:
            if wire == 2:
                size, i = varint(buf, i)
            elif wire in (1, 5):
                size = 8 if wire == 1 else 4
            else:
                raise ValueError("invalid wire type")
            if i + size > len(buf):
                raise ValueError("truncated field")
            value, i = buf[i:i+size], i + size
        yield tag >> 3, value


def many(buf, field):
    return (v for k, v in fields(buf) if k == field)


def attrs(buf, field):
    out = {}
    for entry in many(buf, field):
        kv = dict(fields(entry))
        string = dict(fields(kv[2])).get(1)
        if string is not None:
            out[kv[1].decode()] = string.decode()
    return out


def samples(buf):
    # ExportMetricsServiceRequest -> ResourceMetrics -> ScopeMetrics -> Metric.
    # Metric.gauge (5) contains NumberDataPoint values with field 7 attributes.
    for resource in many(buf, 1):
        if NAME not in resource:
            continue
        host = attrs(next(many(resource, 1), b""), 1).get("host.name")
        for scope in many(resource, 2):
            for metric in many(scope, 2):
                if NAME not in metric:
                    continue
                m = dict(fields(metric))
                if m.get(1) != NAME or 5 not in m:
                    continue
                for point in many(m[5], 1):
                    p = dict(fields(point))
                    if p.get(8, 0) & 1 or 3 not in p:
                        continue
                    if 4 in p:
                        value = struct.unpack("<d", p[4])[0]
                    elif 6 in p:
                        value = struct.unpack("<q", p[6])[0]
                    else:
                        continue
                    labels = attrs(point, 7)
                    yield dict(metric=NAME.decode(), host=host, pool=labels.get("pool"),
                               set=labels.get("set"), value=value,
                               point_ns=struct.unpack("<Q", p[3])[0])


class Receiver(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != "/v1/metrics":
            self.send_error(404)
            return
        peer = self.client_address[0]
        info = dict(ip=peer, t=round(time.monotonic()-started, 3), received_ns=time.time_ns())
        try:
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.headers.get("Content-Encoding", "").lower() == "gzip":
                data = gzip.decompress(data)
            rows = list(samples(data))
            with lock:
                if peer not in seen:
                    seen.add(peer)
                    print(json.dumps(dict(info, event="first-metrics-request")), flush=True)
                for row in rows:
                    print(json.dumps(dict(info, **row), allow_nan=False), flush=True)
        except Exception as e:
            print(json.dumps(dict(info, error=str(e))), flush=True)
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", "0")
        self.end_headers()


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("--bind", default="0.0.0.0")
    args.add_argument("--port", default=4318, type=int)
    cfg = args.parse_args()
    with ThreadingHTTPServer((cfg.bind, cfg.port), Receiver) as server:
        server.serve_forever()
