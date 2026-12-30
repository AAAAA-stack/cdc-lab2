"""One node: the HTTP API. The work is done in the other modules, always while holding the lock."""
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from bank import Bank
from chat import Chat
from network import Network
from store import Store

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}   # e.g. {"node-b": "node-b:8000"}

lock = threading.RLock()
network = Network(NODE_ID, PEERS, lock)
chat = Chat(NODE_ID, network)
store = Store(NODE_ID, network)
bank = Bank(network)


def route(method, path, body):
    """Returns (status, answer)."""
    match method, path:
        case "GET", ["health"]:
            return 200, {"node": NODE_ID}
        case "POST", ["internal"]:
            network.receive(body["from"], body["boot"], body["messages"])
            return 200, {}
        case "POST", ["say"]:
            return 200, chat.say(body["text"])
        case "GET", ["log"]:
            return 200, {"messages": chat.log}
        case "GET", ["kv", key]:
            return 200, {"versions": store.get(key)}
        case "PUT", ["kv", key]:
            return 200, store.put(key, body["value"], body.get("context") or {})
        case "GET", ["balance"]:
            return 200, {"balance": bank.balance}
        case "POST", ["transfer"]:
            error = bank.transfer(body["to"], body["amount"])
            return (400, {"error": error}) if error else (200, {"balance": bank.balance})
        case "POST", ["snapshot"]:
            return 200, {"id": bank.start_snapshot()}
        case "GET", ["snapshot", sid]:
            result = bank.result(sid)
            return (200, result) if result else (404, {"error": "unknown snapshot"})
    return 404, {"error": "not found"}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        path = [unquote(p) for p in urlsplit(self.path).path.strip("/").split("/", 1)]
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = route(self.command, path, body)
                data = json.dumps(answer).encode()      # inside the lock: the answer may be live state
        except (KeyError, TypeError, ValueError) as e:
            status, data = 400, json.dumps({"error": repr(e)}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    network.start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
