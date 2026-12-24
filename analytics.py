import requests
from flask import Flask, jsonify, request
import json
import time

app = Flask(__name__)

with open("configs/analytics.json") as f:
    config = json.load(f)

REGISTRY_ENDPOINT = config["registry_endpoint"].rstrip("/")
STORAGE_SERVICE_NAME = config["storage_service_name"]

@app.route('/stats', methods=['GET'])
def stats():
    try:
        response = requests.get(f"{pick_node()}/stats", timeout=5)
        response.raise_for_status()
        return jsonify(response.json())
    except requests.RequestException as e:
        return jsonify({"error": str(e)}), 500

@app.route('/stats/overall', methods=['GET'])
def overall_stats():
    return forward_to_storage('/stats/overall')

def forward_to_storage(path):
    storage_url = lookup_storage_url()
    if not storage_url:
        return jsonify({"error": "storage service not available"}), 503
    try:
        res = requests.get(f"{storage_url.rstrip('/')}{path}")
        return res.json(), res.status_code
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def lookup_storage_url():
    response = requests.get(
        f"{REGISTRY_ENDPOINT}/services/{STORAGE_SERVICE_NAME}",
        timeout=5,
    )
    response.raise_for_status()
    instance = response.json()
    if not isinstance(instance, dict) or not isinstance(instance.get("url"), str) or not instance["url"]:
        raise requests.RequestException("Registry returned an invalid storage instance")
    return instance["url"]

if __name__ == '__main__':
    host = config.get("host", "127.0.0.1")
    port = config.get("port", 5000)
    app.run(host=host, port=port)