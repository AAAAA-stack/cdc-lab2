"""Parts 1 to 3: chat with a Lamport clock, a vector clock and causal order. Callers hold the lock."""


class Chat:
    def __init__(self, node_id, network):
        self.node_id = node_id
        self.network = network
        self.lamport = 0
        self.vc = {node_id: 0}
        self.log = []           # messages shown, in order
        self.count = {}         # how many messages from each node are in the log
        self.waiting = []       # messages that arrived before something they depend on
        network.handlers["chat"] = self.on_message

    def say(self, text):
        self.lamport += 1
        self.vc[self.node_id] += 1
        message = {"text": text, "from": self.node_id, "lamport": self.lamport, "vc": dict(self.vc),
                   "seen": dict(self.count)}        # what was in our log before this message
        self._append(message)
        self.network.broadcast("chat", message)
        return message

    def on_message(self, sender, message):
        self.waiting.append(message)
        while ready := next((m for m in self.waiting if self._can_show(m)), None):
            self.waiting.remove(ready)
            self._show(ready)                       # may be what another waiting message needs

    def _can_show(self, message):
        return all(self.count.get(node, 0) >= n for node, n in message["seen"].items())

    def _show(self, message):
        """Only now does the message count as received."""
        self.lamport = max(self.lamport, message["lamport"]) + 1
        for node, n in message["vc"].items():
            self.vc[node] = max(self.vc.get(node, 0), n)
        self.vc[self.node_id] += 1
        self._append(message)

    def _append(self, message):
        self.log.append(message)
        self.count[message["from"]] = self.count.get(message["from"], 0) + 1
