import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lock = threading.Lock()
clock = 0
vc = {}
log = []
seen = {}
waiting = []
seen_ids = set()
store = {}
used = {}
outbox = {peer: queue.Queue() for peer in PEERS}


def say(text):
    global clock
    with lock:
        clock += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        msg = {"id": str(uuid.uuid4()), "text": text, "from": NODE_ID, "lamport": clock,
               "vc": dict(vc),
               "seen": dict(seen)}
        show(msg)
        seen_ids.add(msg["id"])
        for q in outbox.values():
            q.put(("/msg", msg))


def show(msg):
    log.append(msg)
    seen[msg["from"]] = seen.get(msg["from"], 0) + 1


def ready(msg):
    return all(seen.get(node, 0) >= count for node, count in msg["seen"].items())


def deliver_waiting():
    global clock
    while True:
        msg = next((m for m in waiting if ready(m)), None)
        if msg is None:
            return
        waiting.remove(msg)
        clock = max(clock, msg["lamport"]) + 1
        for node, count in msg["vc"].items():
            vc[node] = max(vc.get(node, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        show(msg)


def receive(msg):
    with lock:
        if msg["id"] in seen_ids:
            return
        seen_ids.add(msg["id"])
        waiting.append(msg)
        deliver_waiting()


def covers(x, y):
    return all(x.get(node, 0) >= count for node, count in y.items())


def merge(key, new):
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def put(key, value, context):
    with lock:
        used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
        merge(key, version)
        for q in outbox.values():
            q.put(("/replicate", {"key": key, "version": version}))


def sender(peer):
    while True:
        path, body = outbox[peer].get()
        while True:
            try:
                req = urllib.request.Request(f"http://{peer}{path}", json.dumps(body).encode())
                urllib.request.urlopen(req, timeout=1).close()
                break
            except OSError:
                time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": log})
        if self.path.startswith("/kv/"):
            with lock:
                return self.reply(200, {"versions": store.get(self.path[4:], [])})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/msg":
            receive(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/replicate":
            data = self.body()
            with lock:
                merge(data["key"], data["version"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            data = self.body()
            put(self.path[4:], data["value"], data.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
