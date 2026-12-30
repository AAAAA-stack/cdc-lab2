"""Reliable, ordered messages between the nodes.

Every peer has its own outbox and its own sender thread. A message stays in the outbox until the peer has
confirmed it, so a broken network only delays messages. The receiver ignores sequence numbers it has already
handled, so a message that is sent again is still handled once. Order per sender and receiver is kept (FIFO).
"""
import json
import threading
import time
import urllib.request

TIMEOUT = 1             # seconds; connections to a cut node hang until this
RETRY_PAUSE = 0.2
MAX_BATCH = 200


class Network:
    def __init__(self, node_id, peers, lock):
        """peers: {"node-b": "node-b:8000", ...}. lock protects the state of the whole node."""
        self.node_id = node_id
        self.peers = peers
        self.lock = lock
        self.changed = threading.Condition(lock)
        self.outbox = {p: [] for p in peers}        # messages the peer has not confirmed yet
        self.last_sent = {p: 0 for p in peers}      # last sequence number given to a message for this peer
        self.last_received = {p: 0 for p in peers}  # last sequence number handled from this peer
        self.handlers = {}                          # message type -> function(sender, data)

    def start(self):
        for peer in self.peers:
            threading.Thread(target=self._send_loop, args=(peer,), daemon=True).start()

    def send(self, peer, kind, data):
        """Queue a message and return at once. The caller holds the lock."""
        self.last_sent[peer] += 1
        self.outbox[peer].append({"seq": self.last_sent[peer], "kind": kind, "data": data})
        self.changed.notify_all()

    def broadcast(self, kind, data):
        for peer in self.peers:
            self.send(peer, kind, data)

    def receive(self, sender, messages):
        """Handle a batch from a peer. The caller holds the lock."""
        for m in messages:
            if m["seq"] > self.last_received[sender]:       # otherwise a duplicate
                self.last_received[sender] = m["seq"]
                self.handlers[m["kind"]](sender, m["data"])

    def _send_loop(self, peer):
        while True:
            with self.lock:
                while not self.outbox[peer]:
                    self.changed.wait()
                batch = self.outbox[peer][:MAX_BATCH]
                body = json.dumps({"from": self.node_id, "messages": batch}).encode()
            try:                                            # never hold the lock while using the network
                request = urllib.request.Request(f"http://{self.peers[peer]}/internal", body,
                                                 {"Content-Type": "application/json"})
                with urllib.request.urlopen(request, timeout=TIMEOUT) as answer:
                    answer.read()
            except Exception:                               # unreachable or no answer: the same batch again
                time.sleep(RETRY_PAUSE)
                continue
            with self.lock:
                del self.outbox[peer][:len(batch)]
