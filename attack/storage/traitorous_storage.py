import argparse
import json
import math
import statistics
import time
import uuid
from dataclasses import asdict, replace, dataclass
import threading
import sqlite3
from datetime import datetime, timezone
import requests
from flask import Flask, jsonify, request
from collections import Counter

app = Flask(__name__)
lock = threading.Lock()

# Default/fallback value when no (usable) value was received
RETREAT = None


# Return the strict-majority value among `values`, or RETREAT if there
# is no value held by more than half of the votes (e.g. a tie).
def majority(values):
    counts = Counter(values)
    if not counts:
        return RETREAT
    value, count = counts.most_common(1)[0]
    if count > len(values) / 2:
        return value
    return RETREAT


CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS temperatures (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        temperature REAL,
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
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

    def store(self, device_id, temperature, timestamp):
        cursor = self.conn.execute(
            "INSERT INTO temperatures (device_id, temperature, timestamp) VALUES (?, ?, ?)",
            (device_id, temperature, timestamp),
        )
        self.conn.commit()
        return cursor.lastrowid

    def all_records(self):
        cursor = self.conn.execute(
            "SELECT id, device_id, temperature, timestamp FROM temperatures ORDER BY id"
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]


class Node:
    def __init__(self, id, host, port, storage=None, is_traitor=False, vote_delay=0):
        if isinstance(vote_delay, bool) or not isinstance(vote_delay, (int, float)):
            raise ValueError("vote_delay must be a non-negative finite number of seconds")
        try:
            vote_delay = float(vote_delay)
        except OverflowError:
            raise ValueError("vote_delay must be a non-negative finite number of seconds") from None
        if not math.isfinite(vote_delay) or vote_delay < 0:
            raise ValueError("vote_delay must be a non-negative finite number of seconds")
        self.id = id
        self.host = host
        self.port = port
        self.storage = storage if storage is not None else Storage()
        self.peers = []
        
        self.transaction_id = 0
        self.commander_value = {}
        self.peer_votes = {}
        self.current_commander = {}
        
        self.finalized_decisions = set()

        self.is_traitor = is_traitor
        self.vote_delay = vote_delay
        self.lies = {}
        self.fake_temperatures = {}

    def set_peers(self, peers):
        self.peers = peers

    def log_received(self, endpoint, data):
        print(f"Node {self.id} received {endpoint}: {data!r}", flush=True)

    def create_reading(self, device_id, temperature):
        timestamp = datetime.now(timezone.utc).isoformat()
        return Reading(device_id, temperature, timestamp)

    def send_value(self, value, recipient_id):
        if self.is_traitor and recipient_id in self.lies:
            return self.lies[recipient_id]
        return value

    def store(self, device_id, temperature, timestamp):
        return self.storage.store(device_id, temperature, timestamp)

    def accept(self, reading, transaction_id):
        if self.transaction_id > transaction_id:
            print(f"Transaction {transaction_id} rejected due to older transaction ID.")
            return
        self.transaction_id = transaction_id
        self.store(reading.device_id, reading.temperature, reading.timestamp)


def load_config(path):
    with open(path) as config_file:
        return json.load(config_file)


def build_node(config):
    node = Node(
        config["id"],
        config["host"],
        config["port"],
        Storage(),
        is_traitor=config.get("traitor", False),
        vote_delay=config.get("vote_delay", 0))
    
    node.fake_temperatures = {
        int(recipient_id): temperature 
            for recipient_id, temperature in config.get("lies", {}).items()
    }

    for recipient_id, temperature in node.fake_temperatures.items():
        if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
            raise ValueError(f"Fake temperature for node {recipient_id} must be a number")

    return node

def refresh_peers(node, registry_url):
    response = requests.get(
        f"{registry_url.rstrip('/')}/services/all/storage-node",
        timeout=5,
    )
    response.raise_for_status()
    services = response.json()
    instances = services["storage-node"]["instances"]

    node.set_peers([
        {"id": instance["id"], "url": instance["url"]}
            for instance in instances if instance["id"] != node.id
    ])

# Creates fake readings by overriding the temperature while keeping the original device and timestamp intact
def build_lies(node, reading):
    return {
        recipient_id: replace(reading, temperature=temperature)
            for recipient_id, temperature in node.fake_temperatures.items()
    }


def store_if_finalized(node, decision_id, transaction_id):
    with lock:
        # Prevent double finalization for the same instance
        if decision_id in node.finalized_decisions:
            return
        
        # Ensure we have a commander and a commander value for this instance
        commander_id = node.current_commander.get(decision_id)
        if commander_id is None or decision_id not in node.commander_value:
            return

        # Determine which peers' votes are still needed for this instance
        all_ids = {node.id} | {peer["id"] for peer in node.peers}
        # by subtracting the commander and self from all IDs,
        needed_peers = all_ids - {commander_id, node.id}
        # and then checking if we have received votes from all needed peers,
        current_votes = node.peer_votes.get(decision_id, {})
        # using issubset to check if all needed peers have voted
        if not needed_peers.issubset(current_votes.keys()):
            return

        # Collect all votes for this instance: the commander's value plus votes from all needed peers.
        votes = [node.commander_value[decision_id]] + [current_votes[peer_id] for peer_id in needed_peers]
        
        decision = majority(votes)
        if decision is not None:
            node.accept(decision, transaction_id)
        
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

    # A honest commander already knows its own real reading, so it
    # applies it directly rather than "deciding" via consensus. A
    # traitor commander has no single true value, so it is left untouched.
    if not node.is_traitor:
        node.accept(reading, transaction_id)

    node.lies = build_lies(node, reading) if node.is_traitor else {}
    for peer in node.peers:
        sent = node.send_value(reading, peer["id"])
        requests.post(f"{peer['url']}/announce", json={
            "decision_id": decision_id,
            "commander_id": node.id,
            "transaction_id": transaction_id,
            "value": asdict(sent),
        }, timeout=5)

    return jsonify({
        "status": "proposed",
        "decision_id": decision_id,
        "reading": asdict(reading),
    }), 200


@app.route("/announce", methods=["POST"])
def announce():
    node = app.config["NODE"]
    refresh_peers(node, app.config["REGISTRY_URL"])
    data = request.get_json()
    node.log_received("/announce", data)
    decision_id = data["decision_id"]
    commander_id = data["commander_id"]
    transaction_id = data["transaction_id"]
    value = Reading(**data["value"])

    with lock:
        node.commander_value[decision_id] = value
        node.current_commander[decision_id] = commander_id

    voting_peers = [peer for peer in node.peers if peer["id"] != commander_id]
    if node.vote_delay and voting_peers:
        time.sleep(node.vote_delay)

    node.lies = build_lies(node, value) if node.is_traitor else {}
    for peer in voting_peers:
        sent = node.send_value(value, peer["id"])
        vote = {
            "decision_id": decision_id,
            "from_id": node.id,
            "commander_id": commander_id,
            "transaction_id": transaction_id,
            "value": asdict(sent),
        }
        if "decision_deadline" in data:
            vote["decision_deadline"] = data["decision_deadline"]
        requests.post(f"{peer['url']}/vote", json=vote, timeout=5)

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

    with lock:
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

def register(node, registry_url):
    service_data = {
        "service": "storage-node",
        "url": f"http://{node.host}:{node.port}",
        "role": "storage",
        "id": node.id
    }
    response = requests.post(f"{registry_url}/register", json=service_data)
    response.raise_for_status()


def main():
    parser = argparse.ArgumentParser(description="Run a single Byzantine temperature-recording node over HTTP.")
    parser.add_argument("config", help="Path to node JSON config (optional vote_delay in seconds; default 0)")
    args = parser.parse_args()

    config = load_config(args.config)
    node = build_node(config)
    app.config["NODE"] = node
    app.config["REGISTRY_URL"] = config.get("registry_url")
    register(node, app.config["REGISTRY_URL"])
    host = config.get("host", "127.0.0.1")
    print(f"Node {node.id} starting at {host}:{config['port']} (traitor={node.is_traitor})", flush=True)
    app.run(host=host, port=config["port"])


if __name__ == "__main__":
    main()
