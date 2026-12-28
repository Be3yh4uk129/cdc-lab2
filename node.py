"""One node of the chat. Parts 1-3: Lamport and vector clocks, reliable delivery, causal order.
Part 4: replicated key-value store.  Part 6: Chandy-Lamport snapshot."""
import json
import os
import queue
import threading
import time
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.RLock()                        # protects all the data below
clock = 0                                       # Lamport clock
vc = {}                                         # vector clock: node -> number of events
log = []                                        # messages in the order this node got them
waiting = []                                    # messages that arrived too early
store = {}                                      # key -> list of versions {value, vc}
written = {}                                    # key -> highest own counter used
balance = 1000
snapshots = {}                                  # id -> what this node recorded
outbox = {peer.split(":")[0]: queue.Queue() for peer in PEERS}      # node name -> messages to send
sent = {name: 0 for name in outbox}             # number of the last message to each node
received = {name: 0 for name in outbox}         # number of the last message from each node


def send(name, kind, data):
    """Queue a message for one node. Numbered, so the receiver can drop repeats (caller holds the lock)."""
    sent[name] += 1
    outbox[name].put({"from": NODE_ID, "number": sent[name], "kind": kind, "data": data})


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
        for name in outbox:
            send(name, "chat", message)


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
        for name in outbox:
            send(name, "kv", {"key": key, "version": version})


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount                       # the money leaves at once
        send(to, "money", amount)


def record(snapshot_id):
    """Save our balance, start recording all incoming channels, send markers (caller holds the lock)."""
    snapshots[snapshot_id] = {"balance": balance,
                              "in_flight": {name: [] for name in outbox},
                              "open": set(outbox)}          # channels still being recorded
    for name in outbox:
        send(name, "marker", snapshot_id)


def deliver(envelope):
    """A message from another node."""
    global balance
    name, kind, data = envelope["from"], envelope["kind"], envelope["data"]
    with lock:
        if envelope["number"] <= received[name]:            # a repeat
            return
        received[name] = envelope["number"]
        if kind == "chat":
            receive(data)
        elif kind == "kv":
            merge(data["key"], data["version"])
        elif kind == "money":
            balance += data
            for snapshot in snapshots.values():
                if name in snapshot["open"]:                # it was in flight
                    snapshot["in_flight"][name].append(data)
        elif kind == "marker":
            if data not in snapshots:
                record(data)
            snapshots[data]["open"].discard(name)           # nothing more from this channel


def sender(peer):
    """Background thread: deliver messages to one peer, retry until it answers."""
    while True:
        message = outbox[peer.split(":")[0]].get()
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
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                found = snapshots.get(self.path[10:])
                if found is not None:
                    found = {"done": not found["open"], "balance": found["balance"],
                             "in_flight": {n: list(v) for n, v in found["in_flight"].items()}}
            return self.reply(200, found) if found else self.reply(404, {"error": "unknown snapshot"})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[4:], []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {})
        if self.path == "/transfer":
            request = self.body()
            transfer(request["to"], request["amount"])
            return self.reply(200, {})
        if self.path == "/snapshot":
            snapshot_id = uuid.uuid4().hex
            with lock:
                record(snapshot_id)
            return self.reply(200, {"id": snapshot_id})
        if self.path == "/internal":                        # node to node
            deliver(self.body())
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