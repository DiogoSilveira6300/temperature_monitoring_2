from flask import Flask, request, jsonify
from datetime import datetime
import time
import logging
import psutil
import os
import json
import threading
import requests
import re

app = Flask(__name__)

with open("./configs/registry.json") as config_file:
	config = json.load(config_file)

SERVICE_NAME = os.getenv("REGISTRY_SERVICE_NAME", config["service_name"])
HOST = os.getenv("REGISTRY_HOST", config["host"])
PORT = int(os.getenv("REGISTRY_PORT", config["port"]))

PERFORM_LOAD_BALANCING = os.getenv("REGISTRY_PERFORM_LOAD_BALANCING", str(config.get("perform_load_balancing", "true"))).lower() == "true"

START_TIME = time.time()

process = psutil.Process(os.getpid())
process.cpu_percent()

registry = {}
registry_lock = threading.Lock()



@app.route('/register', methods=['POST'])
def register():
	data = request.get_json()
	if not isinstance(data, dict):
		return jsonify({"error": "Request body must be a JSON object"}), 400

	service = data.get("service", data.get("name"))  # "service" preferred, "name" kept for backward compatibility
	url = data.get("url")
	role = data.get("role")
	instance_id = data.get("id")

	if not service or not url:
		return jsonify({"error": "Missing name or url"}), 400
	if not check_service_name(service):
		return jsonify({"error": "Invalid service name"}), 400
	if isinstance(instance_id, bool) or not isinstance(instance_id, int):
		return jsonify({"error": "Instance id must be an integer"}), 400

	instance = {
		"url": url,
		"timestamp": datetime.utcnow().isoformat(),
		"id": instance_id
	}

	with registry_lock:
		upsert_instance(service, role, instance)
	
	return jsonify({"message": f"{service} registered"}), 200


@app.route('/services', methods=['GET'])
def services():
	with registry_lock:
		return jsonify(registry)

@app.route('/services/<service>', methods=['GET'])
def get_service(service):
	service = pick_service(service) if check_service_name(service) else None
	if service:
		return jsonify(service)
	else:
		return jsonify({"error": "Not found"}), 404

@app.route('/services/all/<name>', methods=['GET'])
def get_services_with_name(name):
	with registry_lock:
		result = {}
		for service, entry in registry.items():
			if service.startswith(name):
				result[service] = entry
		return jsonify(result)

# Pick an instance of the named service with a round-robin strategy
def pick_service(name):
	with registry_lock:
		instances = registry.get(name, {}).get("instances", [])
		if not instances:
			return None
		instance = instances.pop(0)
		instances.append(instance)
		return instance


# Confirm that the service name follows the expected pattern: <name>-<role>-<id>
def check_service_name(name):
	pattern = r"^[a-zA-Z0-9]+-[a-zA-Z0-9]+$"
	return isinstance(name, str) and re.fullmatch(pattern, name) is not None


# Add or refresh an instance for a service; must be called while holding registry_lock
def upsert_instance(service, role, instance):
	if service not in registry:
		registry[service] = {"role": role, "instances": []}
	if role:
		registry[service]["role"] = role
	for existing in registry[service]["instances"]:
		if existing["url"] == instance["url"]:
			existing["timestamp"] = instance["timestamp"]
			existing["id"] = instance["id"]
			break
	else:
		registry[service]["instances"].append(instance)


if __name__ == '__main__':
	app.run(host=HOST, port=PORT)
  