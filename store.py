"""Part 4: a replicated key-value store that keeps concurrent versions. Callers hold the lock."""


def covers(x, y):
    """True if clock x is equal to clock y or after it."""
    return all(x.get(node, 0) >= n for node, n in y.items())


class Store:
    def __init__(self, node_id, network):
        self.node_id = node_id
        self.network = network
        self.versions = {}      # key -> versions, none of which is after another one
        self.counter = {}       # key -> last counter this node used for a write to that key
        network.handlers["write"] = lambda sender, data: self._add(data["key"], data["version"])

    def get(self, key):
        return self.versions.get(key, [])

    def put(self, key, value, context):
        own = max(self.counter.get(key, 0), context.get(self.node_id, 0)) + 1
        self.counter[key] = own
        version = {"value": value, "vc": {**context, self.node_id: own}}
        self._add(key, version)
        self.network.broadcast("write", {"key": key, "version": version})
        return version

    def _add(self, key, new):
        old = self.get(key)
        if any(covers(v["vc"], new["vc"]) for v in old):
            return              # we already have this version or a later one
        self.versions[key] = [v for v in old if not covers(new["vc"], v["vc"])] + [new]
