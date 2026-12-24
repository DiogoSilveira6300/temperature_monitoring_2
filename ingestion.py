import requests
from flask import Flask, jsonify, request
import json
import ssl

app = Flask(__name__)

with open("configs/ingestion.json") as f:
    config = json.load(f)

REGISTRY_URL = config["registry_url"]
TARGET_NODE = config.get("target_node")


def resolve_target_node():
    if TARGET_NODE:
        return TARGET_NODE
    response = requests.get(f"{REGISTRY_URL}/services/storage-node", timeout=5)
    response.raise_for_status()
    return response.json()["url"]

@app.route('/ingest', methods=['POST'])
def ingest():
    data = request.get_json()

    if not isinstance(data, dict) or not isinstance(data.get("device_id"), str):
        return jsonify({"error": "device_id is required"}), 400

    connection = request.environ.get("werkzeug.socket")
    if not isinstance(connection, ssl.SSLSocket):
        return jsonify({"error": "Client certificate required"}), 403

    certificate = connection.getpeercert()
    identities = [
        value for kind, value in certificate.get("subjectAltName", ())
            if kind == "URI" and value.startswith("urn:byz:sensor:")
    ]

    if identities != [f"urn:byz:sensor:{data['device_id']}"]:
        return jsonify({"error": "Certificate does not match device_id"}), 403

    try:
        target_node = resolve_target_node()
        response = requests.post(f"{target_node}/store", json=data)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        print(f"Error ingesting data to target node: {e}")
        return jsonify({"error": str(e)}), 500

def register(registry_url):
    service_data = {
        "service": config["service_name"],
        "url": f"https://localhost:{config['port']}",
        "role": "consumer",
        "id": 99
    }
    response = requests.post(f"{registry_url}/register", json=service_data)
    response.raise_for_status()

if __name__ == '__main__':
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain("pki/ingestion/ingestion.crt", "pki/ingestion/ingestion.key")
    context.load_verify_locations("pki/ca.crt")
    context.verify_mode = ssl.CERT_REQUIRED

    register(config["registry_url"])

    host = config.get("host", "127.0.0.1")
    port = config.get("port", 5000)
    app.run(host=host, port=port, ssl_context=context)