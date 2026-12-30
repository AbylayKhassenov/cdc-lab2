"""One node of the chat. Part 1: Lamport clock."""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()                          # protects clock, log and seen_ids
clock = 0                                        # Lamport clock
log = []                                         # messages in the order this node got them
seen_ids = set()                                 # to ignore duplicates
outbox = {peer: queue.Queue() for peer in PEERS} # messages still to be sent, one queue per peer


def say(text):
    global clock
    with lock:
        clock += 1                               # sending is one event
        msg = {"id": str(uuid.uuid4()), "text": text, "from": NODE_ID, "lamport": clock}
        log.append(msg)
        seen_ids.add(msg["id"])
        for q in outbox.values():
            q.put(msg)


def receive(msg):
    global clock
    with lock:
        if msg["id"] in seen_ids:                # duplicate: not an event
            return
        clock = max(clock, msg["lamport"]) + 1
        log.append(msg)
        seen_ids.add(msg["id"])


def sender(peer):
    """Background thread: sends the messages for one peer and retries until the peer answers."""
    while True:
        msg = outbox[peer].get()
        while True:
            try:
                req = urllib.request.Request(f"http://{peer}/msg", json.dumps(msg).encode())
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
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def do_POST(self):
        if self.path == "/say":                             # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/msg":                             # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
