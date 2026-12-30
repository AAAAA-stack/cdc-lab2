"""Part 6: bank accounts and the Chandy-Lamport snapshot. Callers hold the lock.

Transfers and markers use the same FIFO channel, so a marker separates the money sent before the sender
recorded its balance from the money sent after it.
"""
import uuid


class Bank:
    def __init__(self, network):
        self.network = network
        self.balance = 1000
        self.snapshots = {}
        network.handlers["transfer"] = self.on_transfer
        network.handlers["marker"] = self.on_marker

    def transfer(self, to, amount):
        """Returns an error text, or None if the money was sent."""
        if to not in self.network.peers:
            return "unknown receiver"
        if type(amount) is not int or amount <= 0:
            return "amount must be a positive integer"
        if amount > self.balance:
            return "not enough money"
        self.balance -= amount
        self.network.send(to, "transfer", amount)

    def on_transfer(self, sender, amount):
        self.balance += amount
        for s in self.snapshots.values():
            if sender in s["open"]:             # sent before the sender's marker: it was in flight
                s["in_flight"][sender].append(amount)

    def start_snapshot(self):
        sid = uuid.uuid4().hex
        self._record(sid)
        return sid

    def on_marker(self, sender, sid):
        if sid not in self.snapshots:
            self._record(sid)
        self.snapshots[sid]["open"].discard(sender)     # everything from this sender is recorded

    def _record(self, sid):
        """Record our balance and send markers, in one step: the caller holds the lock."""
        self.snapshots[sid] = {"balance": self.balance, "in_flight": {p: [] for p in self.network.peers},
                               "open": set(self.network.peers)}     # channels without a marker so far
        self.network.broadcast("marker", sid)

    def result(self, sid):
        s = self.snapshots.get(sid)
        return s and {"done": not s["open"], "balance": s["balance"], "in_flight": s["in_flight"]}
