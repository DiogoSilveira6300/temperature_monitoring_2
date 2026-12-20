import argparse
import requests
import json

with open("configs/sensor.json") as f:
    config = json.load(f)

REGISTRY_URL = config["registry_endpoint"]
INGESTION_SERVICE_NAME = config["ingestion_service_name"]

def send_data(data):
    print("Request payload:", json.dumps(data))
    ingestion_url = get_ingestion_service_url()
    try:
        response = requests.post(
            f"{ingestion_url}/ingest",
            json=data,
            cert=("pki/sensor/sensor.crt", "pki/sensor/sensor.key"),
            verify="pki/ca.crt",
            timeout=5,
        )
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        print(f"Error sending data to ingestion node: {e}")
        return {"error": str(e)}

def get_ingestion_service_url():
    response = requests.get(f"{REGISTRY_URL}/services/{INGESTION_SERVICE_NAME}")
    response.raise_for_status()
    service_info = response.json()
    return service_info["url"]

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send a sensor temperature reading to the ingestion service.")
    parser.add_argument("temperature", type=float, help="Temperature reading to send")
    args = parser.parse_args()

    sample_data = {
        "device_id": config["device_id"],
        "temperature": args.temperature
    }
    print(send_data(sample_data))