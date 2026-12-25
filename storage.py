import argparse
import json
import math
import statistics
import uuid
from dataclasses import asdict, dataclass
import threading
import sqlite3
from datetime import datetime, timezone
import requests
from flask import Flask, jsonify, request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import time

app = Flask(__name__)
lock = threading.Lock()

DEFAULT_DECISION_TIMEOUT = 2  # seconds

# Default/fallback value when no (usable) value was received
RETREAT = None


# Return the strict-majority value among `values`, or RETREAT if there
# is no value held by more than half of the votes (e.g. a tie).
def majority(values, decision_id):
    counts = Counter(values)
    value, count = counts.most_common(1)[0]
    if count > len(values) / 2:
        return value
    print("No strict majority found, returning RETREAT" +
        " for decision with ID:", decision_id, flush=True)
    return RETREAT


CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS temperatures (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        temperature REAL,
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
        decision_id TEXT,
        commander_id TEXT
    )
"""


@dataclass(frozen=True)
class Reading:
    device_id: str
    temperature: float
    timestamp: str


class Storage:
    def __init__(self):
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.execute(CREATE_TABLE_SQL)
        self.conn.commit()

    def store(self, device_id, temperature, timestamp, decision_id, commander_id):
        cursor = self.conn.execute(
            "INSERT INTO temperatures (device_id, temperature, timestamp, decision_id, commander_id) VALUES (?, ?, ?, ?, ?)",
            (device_id, temperature, timestamp, decision_id, commander_id),
        )
        self.conn.commit()
        return cursor.lastrowid

    def all_records(self):
        cursor = self.conn.execute(
            "SELECT id, device_id, temperature, timestamp, decision_id, commander_id FROM temperatures ORDER BY id"
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]


class Node:
    def __init__(self, id, host, port, storage=None, decision_timeout=DEFAULT_DECISION_TIMEOUT):
        if isinstance(decision_timeout, bool) or not isinstance(decision_timeout, (int, float)):
            raise ValueError("decision_timeout must be a positive finite number of seconds")
        self.id = id
        self.host = host
        self.port = port
        self.storage = storage if storage is not None else Storage()
        self.decision_timeout = decision_timeout
        self.peers = []
        
        self.transaction_id = 0
        self.commander_value = {}
        self.peer_votes = {}
        self.current_commander = {}
        self.decision_deadline = {}
        self.decision_peers = {}
        self.decision_peers_lock = threading.Lock()
        
        self.finalized_decisions = set()
        self.decision_transactions = {}

    def set_peers(self, peers):
        self.peers = peers

    def log_received(self, endpoint, data):
        print(f"Received {endpoint}: {data!r}", flush=True)

    def create_reading(self, device_id, temperature):
        timestamp = datetime.now(timezone.utc).isoformat()
        return Reading(device_id, temperature, timestamp)

    def store(self, device_id, temperature, timestamp, decision_id, commander_id):
        return self.storage.store(device_id, temperature, timestamp, decision_id, commander_id)

    def accept(self, reading, transaction_id, decision_id, commander_id):
        if self.transaction_id > transaction_id:
            print(f"Transaction {transaction_id} rejected due to older transaction ID.")
            return
        self.transaction_id = transaction_id
        self.store(reading.device_id, reading.temperature, reading.timestamp, decision_id, commander_id)


def load_config(path):
    with open(path) as config_file:
        return json.load(config_file)


def build_node(config):
    node = Node(
        config["id"],
        config["host"],
        config["port"],
        Storage(),
        decision_timeout=config.get("decision_timeout", DEFAULT_DECISION_TIMEOUT))

    return node

def fetch_peers(node, registry_url):
    response = requests.get(
        f"{registry_url.rstrip('/')}/services/all/storage-node",
        timeout=5,
    )
    response.raise_for_status()
    services = response.json()
    instances = services["storage-node"]["instances"]

    return [
        {"id": instance["id"], "url": instance["url"]}
            for instance in instances if instance["id"] != node.id
    ]


def refresh_peers(node, registry_url):
    node.set_peers(fetch_peers(node, registry_url))


def peers_for_decision(node, decision_id, registry_url):
    with node.decision_peers_lock:
        with lock:
            if decision_id in node.decision_peers:
                return node.decision_peers[decision_id]

        peers = fetch_peers(node, registry_url)
        with lock:
            node.decision_peers[decision_id] = peers
        return peers


def send_peer_message(node, peer, endpoint, payload, deadline):
    remaining = deadline - time.time()
    if remaining <= 0:
        print(
            f"Deadline expired before sending {endpoint} to peer {peer['id']}.",
            flush=True,
        )
        return

    try:
        response = requests.post(
            f"{peer['url']}/{endpoint}", json=payload, timeout=remaining
        )
        response.raise_for_status()
    except requests.RequestException as error:
        print(
            f"Failed to send {endpoint} to peer {peer['id']}: {error}",
            flush=True,
        )


def broadcast(node, peers, endpoint, payload, deadline):
    if not peers:
        return

    with ThreadPoolExecutor(max_workers=len(peers)) as executor:
        futures = [
            executor.submit(send_peer_message, node, peer, endpoint, payload, deadline)
            for peer in peers
        ]
        for future in futures:
            future.result()


def store_if_finalized(node, decision_id, transaction_id):
    with lock:
        # Prevent double finalization for the same instance
        if decision_id in node.finalized_decisions:
            return
        
        expired = time.time() >= node.decision_deadline[decision_id]

        # Ensure we have a commander and a commander value for this instance
        commander_id = node.current_commander.get(decision_id)
        needed_peers = {peer["id"] for peer in node.decision_peers[decision_id]} - {commander_id}
        current_votes = node.peer_votes.get(decision_id, {})

        missing_commander = decision_id not in node.commander_value
        missing_votes = needed_peers - current_votes.keys()
        missing_messages = missing_commander or bool(missing_votes)
        if not expired and missing_messages:
            return

        if expired and missing_messages:
            if missing_commander:
                print(
                    f"Missing announcement from commander {commander_id!r}, for decision {decision_id}",
                    flush=True,
                )
            if missing_votes:
                print(
                    f"Missing votes from peers {sorted(missing_votes, key=str)!r}, for decision {decision_id}",
                    flush=True,
                )
            print(
                f"Decision {decision_id} has missing messages. Missing messages are treated as RETREAT.",
                flush=True,
            )

        votes = [node.commander_value.get(decision_id, RETREAT)]
        votes += [current_votes.get(peer_id, RETREAT) for peer_id in needed_peers]
        
        decision = majority(votes, decision_id)
        if decision is not None:
            node.accept(decision, transaction_id, decision_id, commander_id)
        else:
            print(
                f"Decision {decision_id} could not reach a majority - RETREAT.",
                flush=True,
            )
        
        node.finalized_decisions.add(decision_id)


@app.route("/store", methods=["POST"])
def store():
    node = app.config["NODE"]
    refresh_peers(node, app.config["REGISTRY_URL"])
    data = request.get_json()
    node.log_received("/store", data)
    reading = node.create_reading(data["device_id"], data["temperature"])
    decision_id = str(uuid.uuid4())
    transaction_id = node.transaction_id + 1

    # A commander already knows its own reading, so it applies it
    # directly rather than "deciding" via consensus.
    node.accept(reading, transaction_id, decision_id, node.id)

    node.decision_deadline[decision_id] = time.time() + node.decision_timeout

    broadcast(node, node.peers, "announce", {
        "decision_id": decision_id,
        "commander_id": node.id,
        "transaction_id": transaction_id,
        "value": asdict(reading),
        "decision_deadline": node.decision_deadline[decision_id],
    }, node.decision_deadline[decision_id])

    return jsonify({
        "status": "proposed",
        "decision_id": decision_id,
        "reading": asdict(reading),
        "commander_id": node.id,
    }), 200


@app.route("/announce", methods=["POST"])
def announce():
    node = app.config["NODE"]
    data = request.get_json()
    node.log_received("/announce", data)
    decision_id = data["decision_id"]
    commander_id = data["commander_id"]
    transaction_id = data["transaction_id"]
    value = Reading(**data["value"])
    decision_deadline = data.get("decision_deadline")
    peers = peers_for_decision(node, decision_id, app.config["REGISTRY_URL"])

    with lock:
        if (decision_id in node.decision_transactions and node.decision_transactions[decision_id] != transaction_id):
            return jsonify({"error": "Conflicting transaction ID"}), 400
        node.decision_transactions[decision_id] = transaction_id
        if decision_id not in node.decision_deadline:
            node.decision_deadline[decision_id] = (
                decision_deadline if decision_deadline is not None
                else time.time() + node.decision_timeout
            )
        node.commander_value[decision_id] = value
        node.current_commander[decision_id] = commander_id

    voting_peers = [peer for peer in peers if peer["id"] != commander_id]
    broadcast(node, voting_peers, "vote", {
        "decision_id": decision_id,
        "from_id": node.id,
        "commander_id": commander_id,
        "transaction_id": transaction_id,
        "value": asdict(value),
        "decision_deadline": node.decision_deadline[decision_id],
    }, node.decision_deadline[decision_id])

    # Commander announcements may arrive before all votes are collected
    store_if_finalized(node, decision_id, transaction_id)
    return jsonify({"status": "announced"}), 200


@app.route("/vote", methods=["POST"])
def vote():
    node = app.config["NODE"]
    data = request.get_json()
    node.log_received("/vote", data)
    decision_id = data["decision_id"]
    from_id = data["from_id"]
    commander_id = data["commander_id"]
    transaction_id = data["transaction_id"]
    value = Reading(**data["value"])
    decision_deadline = data.get("decision_deadline")
    peers_for_decision(node, decision_id, app.config["REGISTRY_URL"])

    with lock:
        if (decision_id in node.decision_transactions and node.decision_transactions[decision_id] != transaction_id):
            return jsonify({"error": "Conflicting transaction ID"}), 400
        node.decision_transactions[decision_id] = transaction_id
        if decision_id not in node.decision_deadline:
            node.decision_deadline[decision_id] = (
                decision_deadline if decision_deadline is not None
                else time.time() + node.decision_timeout
            )
        # Record or replace this peer's vote for the decision
        node.peer_votes.setdefault(decision_id, {})[from_id] = value
        node.current_commander.setdefault(decision_id, commander_id)

    store_if_finalized(node, decision_id, transaction_id)
    return jsonify({"status": "recorded"}), 200


@app.route("/stats/overall", methods=["GET"])
def stats():
    node = app.config["NODE"]
    node.log_received("/stats", None)
    rows = node.storage.all_records()
    if not rows:
        return jsonify({"error": "No data"}), 404
    temperatures = [row["temperature"] for row in rows]
    return jsonify({
        "latest": round(rows[-1]["temperature"], 2),
        "highest": round(max(temperatures), 2),
        "lowest": round(min(temperatures), 2),
        "average": round(statistics.mean(temperatures), 2),
        "median": round(statistics.median(temperatures), 2),
    })

@app.route("/all", methods=["GET"])
def all_records():
    node = app.config["NODE"]
    rows = node.storage.all_records()
    return jsonify(rows)

def register(node, registry_url):
    service_data = {
        "service": "storage-node",
        "url": f"http://{node.host}:{node.port}",
        "role": "storage",
        "id": node.id
    }
    response = requests.post(f"{registry_url}/register", json=service_data)
    response.raise_for_status()


def check_deadlines(node):
    while True:
        with lock:
            expired = [
                (decision_id, transaction_id)
                for decision_id, transaction_id in node.decision_transactions.items()
                    if decision_id not in node.finalized_decisions and time.time() >= node.decision_deadline[decision_id]
            ]

        for decision_id, transaction_id in expired:
            store_if_finalized(node, decision_id, transaction_id)

        time.sleep(0.1)

def main():
    parser = argparse.ArgumentParser(description="Run a single Byzantine temperature-recording node over HTTP.")
    parser.add_argument("config", help="Path to node JSON config (optional decision_timeout in seconds; default 2)")
    args = parser.parse_args()

    config = load_config(args.config)
    node = build_node(config)
    app.config["NODE"] = node
    app.config["REGISTRY_URL"] = config.get("registry_url")
    register(node, app.config["REGISTRY_URL"])
    host = config.get("host", "127.0.0.1")
    print(f"Node {node.id} starting at {host}:{config['port']}", flush=True)
    threading.Thread(target=check_deadlines, args=(node,), daemon=True).start()
    app.run(host=host, port=config["port"])


if __name__ == "__main__":
    main()
