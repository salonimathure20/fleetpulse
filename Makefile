PROTO := proto/fleetpulse/v1/fleet.proto
IMAGE ?= fleetpulse:latest
CLUSTER ?= fleetpulse

.PHONY: install proto test up down logs robots watch image kind-up kind-load k8s-apply k8s-robots k8s-delete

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
