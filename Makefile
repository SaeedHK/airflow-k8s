# Makefile for managing the Airflow development environment

CHART_PATH   = ./helm/airflow-k8s
NAMESPACE    = airflow-dev
RELEASE_NAME = airflow-dev
VALUES_FILE  = $(CHART_PATH)/values-dev.yaml
WORKER_IMAGE = airflow-k8s-worker
BASE_IMAGE   = airflow-k8s-base
IMAGE_TAG    = dev

# --- Development ---

format:
	poetry run ruff format .

lint:
	poetry run ruff check .

typecheck:
	poetry run pyright

test:
	poetry run pytest -v

test-unit:
	poetry run pytest -v -m "not integration"

test-integration:
	poetry run pytest -v -m integration

# --- Docker ---

requirements.txt:
	@poetry show --only=main | awk '{print $$1"=="$$2}' > requirements.txt

build-images: requirements.txt
	@docker build -t $(WORKER_IMAGE):$(IMAGE_TAG) -f docker/worker/Dockerfile .
	@docker build -t $(BASE_IMAGE):$(IMAGE_TAG) -f docker/base/Dockerfile .

push-images: build-images
	@ECR_URL=$$(cd terraform && terraform output -raw ecr_repository_url) && \
	aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $$(echo $$ECR_URL | cut -d'/' -f1) && \
	docker tag $(WORKER_IMAGE):$(IMAGE_TAG) $$ECR_URL:worker-latest && \
	docker push $$ECR_URL:worker-latest && \
	docker tag $(BASE_IMAGE):$(IMAGE_TAG) $$ECR_URL:base-latest && \
	docker push $$ECR_URL:base-latest

# --- Minikube ---

minikube-start:
	@if [ "$$(uname)" = "Darwin" ]; then docker context use desktop-linux; else docker context use default; fi
	@minikube start --driver=docker --cache-images=true --memory=8192
	@eval $$(minikube docker-env) && $(MAKE) build-images
	@kubectl config use-context minikube
	@echo ">>> Mounting dags and src to minikube"
	@minikube mount "$$(pwd)/dags:/mnt/dags" &
	@minikube mount "$$(pwd)/src/airflow_k8s:/mnt/airflow_k8s"

k8s-start:
	@helm dependency update $(CHART_PATH)
	@kubectl create namespace $(NAMESPACE) 2>/dev/null || true
	@helm install $(RELEASE_NAME) $(CHART_PATH) \
		--namespace $(NAMESPACE) \
		--values $(VALUES_FILE) \
		--wait

k8s-stop:
	@pkill -f "kubectl port-forward" || true
	@helm uninstall $(RELEASE_NAME) --namespace $(NAMESPACE) 2>/dev/null || true
	@kubectl delete namespace $(NAMESPACE) 2>/dev/null || true

# --- Port Forwards ---

ui:
	@kubectl port-forward -n $(NAMESPACE) svc/$(RELEASE_NAME)-api-server 8080:8080 > /dev/null 2>&1 &
	@echo ">>> Airflow UI: http://localhost:8080"

minio-ui:
	@kubectl port-forward -n $(NAMESPACE) svc/$(RELEASE_NAME)-minio-console 9001:9001 > /dev/null 2>&1 &
	@echo ">>> MinIO Console: http://localhost:9001 (minioadmin/minioadmin)"

grafana-ui:
	@kubectl port-forward -n $(NAMESPACE) svc/$(RELEASE_NAME)-grafana 3000:80 > /dev/null 2>&1 &
	@echo ">>> Grafana: http://localhost:3000 (admin/admin)"

all-ui: ui minio-ui grafana-ui

stop-port-forwards:
	@pkill -f "kubectl port-forward" || true
