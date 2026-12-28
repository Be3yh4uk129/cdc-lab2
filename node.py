"""One node of the chat. Parts 1-3: Lamport and vector clocks, reliable delivery, causal order.
Part 4: replicated key-value store."""
import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()                         # protects all the data below
clock = 0                                       # Lamport clock
vc = {}                                         # vector clock: node -> number of events
log = []                                        # messages in the order this node got them
seen_ids = set()                                # (sender, lamport) of received messages
waiting = []                                    # messages that arrived too early
store = {}                                      # key -> list of versions {value, vc}
written = {}                                    # key -> highest own counter used
outbox = {peer: queue.Queue() for peer in PEERS}


def counts():
    """How many messages from each node are in the log."""
    result = {}
    for m in log:
        result[m["from"]] = result.get(m["from"], 0) + 1
    return result


def say(text):
    """A client sends a message through this node."""
    global clock
    with lock:
        clock += 1                              # sending is one event
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": clock, "vc": dict(vc),   # a copy of the clock
                   "seen": counts()}                     # what was in the log before this message
        log.append(message)
        for q in outbox.values():
            q.put(message)


def ready(message):
    """Do we already have everything the sender had?"""
    mine = counts()
    return all(mine.get(node, 0) >= n for node, n in message["seen"].items())


def show(message):
    """Put a message into the log. Only now it counts as received (caller holds the lock)."""
    global clock
    clock = max(clock, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1        # receiving is one event
    log.append(message)


def receive(message):
    """A message from another node."""
    with lock:
        key = (message["from"], message["lamport"])
        if key in seen_ids:                     # a duplicate is not an event
            return
        seen_ids.add(key)
        waiting.append(message)
        while True:                             # one shown message may unblock others
            message = next((m for m in waiting if ready(m)), None)
            if message is None:
                break
            waiting.remove(message)
            show(message)


def after(x, y):
    """Is clock x the same as y or later: every counter is at least as large?"""
    return all(x.get(node, 0) >= n for node, n in y.items())


def merge(key, new):
    """Add a version unless we already have it or a newer one (caller holds the lock)."""
    versions = store.get(key, [])
    if any(after(old["vc"], new["vc"]) for old in versions):
        return
    store[key] = [old for old in versions if not after(new["vc"], old["vc"])] + [new]


def put(key, value, context):
    """A client writes through this node."""
    with lock:
        counter = max(written.get(key, 0), context.get(NODE_ID, 0)) + 1     # never used twice
        written[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        merge(key, version)
        for q in outbox.values():
            q.put({"key": key, "version": version})


def sender(peer):
    """Background thread: deliver messages to one peer, retry until it answers."""
    while True:
        message = outbox[peer].get()
        data = json.dumps(message).encode()
        while True:
            try:
                req = urllib.request.Request(f"http://{peer}/internal", data, {"Content-Type": "application/json"})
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
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[4:], []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {})
        if self.path == "/internal":                        # node to node
            message = self.body()
            if "key" in message:                            # a version of a key
                with lock:
                    merge(message["key"], message["version"])
            else:                                           # a chat message
                receive(message)
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            request = self.body()
            put(self.path[4:], request["value"], request.get("context", {}))
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()