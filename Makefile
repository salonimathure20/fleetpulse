PROTO := proto/fleetpulse/v1/fleet.proto
IMAGE ?= fleetpulse:latest
CLUSTER ?= fleetpulse

.PHONY: install proto test up down logs robots watch demo demo-reset image kind-up kind-load k8s-apply k8s-robots k8s-delete

install:            ## local install (inside an activated venv)
	pip install -e '.[dev]'
	$(MAKE) proto

proto:              ## generate python stubs from the .proto contract
	python -m grpc_tools.protoc -Iproto --python_out=src --pyi_out=src --grpc_python_out=src $(PROTO)

test: proto
	pytest -q

# ---- docker compose -------------------------------------------------
up:
	docker compose up --build -d
down:
	docker compose down -v
logs:
	docker compose logs -f ingest monitor maintenance
robots:
	docker compose run --rm robots
watch:
	docker compose run --rm watcher

# ---- demo: clean stack + dashboard + 5 minutes of robots ---------------
DURATION ?= 300
ROBOTS ?= 5
demo:
	docker compose down -v --remove-orphans >/dev/null 2>&1 || true
	docker compose up --build -d
	@echo "waiting for the dashboard..."; until curl -sf localhost:8080/healthz >/dev/null; do sleep 1; done
	@echo "dashboard: http://localhost:8080"; (open http://localhost:8080 2>/dev/null || true)
	@sleep 3
	ROBOTS=$(ROBOTS) DURATION=$(DURATION) docker compose run --rm robots
demo-reset:          ## wipe all Kafka data and stop everything
	docker compose down -v --remove-orphans

# ---- kubernetes (kind) ----------------------------------------------
image:
	docker build -t $(IMAGE) .
kind-up:
	kind create cluster --name $(CLUSTER)
kind-load: image
	kind load docker-image $(IMAGE) --name $(CLUSTER)
k8s-apply:
	kubectl apply -k k8s/
k8s-robots:
	kubectl -n fleetpulse delete job robots --ignore-not-found
	kubectl apply -f k8s/jobs/robots-job.yaml
	kubectl -n fleetpulse logs -f job/robots --pod-running-timeout=120s
k8s-delete:
	kubectl delete -k k8s/
