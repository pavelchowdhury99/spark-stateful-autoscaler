CLUSTER_NAME := spark-autoscale
KUBECONFIG := $(CURDIR)/.kubeconfig
PYTHONPATH := $(CURDIR)

up:
	sed "s|__REPO__|$(CURDIR)|" kind-config.yaml > .kind-config.rendered.yaml
	kind create cluster --name $(CLUSTER_NAME) --kubeconfig $(KUBECONFIG) --config .kind-config.rendered.yaml || true
	kubectl --kubeconfig $(KUBECONFIG) apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
	kubectl --kubeconfig $(KUBECONFIG) patch deployment metrics-server -n kube-system --type='json' \
	  -p='[{"op": "add", "path": "/spec/template/spec/containers/0/args/-", "value": "--kubelet-insecure-tls"}]'

# Only needed once (or when dependencies change): app code is mounted, not baked in.
build-load:
	docker build -t spark-stateful-demo:latest -f docker/Dockerfile.spark .
	docker build -t spark-kopf-autoscaler:latest -f docker/Dockerfile.operator .
	kind load docker-image spark-stateful-demo:latest --name $(CLUSTER_NAME)
	kind load docker-image spark-kopf-autoscaler:latest --name $(CLUSTER_NAME)

# Pick up code changes without rebuilding images.
reload:
	kubectl --kubeconfig $(KUBECONFIG) rollout restart deploy/spark-stateful-driver deploy/spark-kopf-autoscaler -n spark-autoscale

deploy:
	kubectl --kubeconfig $(KUBECONFIG) apply -f k8s/00-namespace-rbac-crd.yaml
	kubectl --kubeconfig $(KUBECONFIG) apply -f k8s/01-kafka.yaml
	kubectl --kubeconfig $(KUBECONFIG) rollout status deployment/kafka -n spark-autoscale
	kubectl --kubeconfig $(KUBECONFIG) exec -n spark-autoscale deploy/kafka -- /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 --create --if-not-exists --topic events --partitions 4 --replication-factor 1
	kubectl --kubeconfig $(KUBECONFIG) apply -f k8s/02-spark-driver.yaml
	kubectl --kubeconfig $(KUBECONFIG) apply -f k8s/03-kopf-operator-and-cr.yaml

spike:
	@echo "Producing 20,000 events into Kafka topic 'events'..."
	kubectl --kubeconfig $(KUBECONFIG) exec -n spark-autoscale deploy/kafka -- bash -c \
	  'awk "BEGIN{for(i=0;i<20000;i++) printf \"{\\\"user\\\":\\\"user_%d\\\",\\\"value\\\":%d}\n\", i%30, i}" | \
	   /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events'

status:
	kubectl --kubeconfig $(KUBECONFIG) get ssa -n spark-autoscale -w

pods:
	kubectl --kubeconfig $(KUBECONFIG) get pods -n spark-autoscale -w

logs-operator:
	kubectl --kubeconfig $(KUBECONFIG) logs -n spark-autoscale deploy/spark-kopf-autoscaler -f

down:
	kind --kubeconfig $(KUBECONFIG) delete cluster --name $(CLUSTER_NAME)
