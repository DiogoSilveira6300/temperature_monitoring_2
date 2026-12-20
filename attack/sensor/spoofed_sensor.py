import argparse
import json
from pathlib import Path

import requests

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
CA_CERT = REPO_ROOT / "pki" / "ca.crt"

with open(SCRIPT_DIR / "configs" / "sensor.json") as f:
    config = json.load(f)

REGISTRY_URL = config["registry_endpoint"]
INGESTION_SERVICE_NAME = config["ingestion_service_name"]

def get_ingestion_service_url():
    response = requests.get(f"{REGISTRY_URL}/services/{INGESTION_SERVICE_NAME}")
    response.raise_for_status()
    return response.json()["url"]

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send a spoofed sensor reading directly to the ingestion service.")
    parser.add_argument("--device-id", required=True, help="Device ID to spoof")
    parser.add_argument("--temperature", type=float, required=True, help="Temperature value to send")
    parser.add_argument("--cert", help="Path to a client certificate to present (e.g. a self-signed cert). If omitted, no certificate is sent.")
    parser.add_argument("--key", help="Path to the private key matching --cert.")
    args = parser.parse_args()

    if bool(args.cert) != bool(args.key):
        parser.error("--cert and --key must be provided together")

    payload = {"device_id": args.device_id, "temperature": args.temperature}
    try:
        response = requests.post(
            f"{get_ingestion_service_url()}/ingest",
            json=payload,
            cert=(args.cert, args.key) if args.cert else None,
            verify=str(CA_CERT),
            timeout=5,
        )
        print(f"HTTP {response.status_code}: {response.text}")
    except requests.RequestException as e:
        raise SystemExit(f"HTTPS request failed: {e}")