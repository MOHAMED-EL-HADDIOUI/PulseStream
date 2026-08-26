# PulseStream — Kubernetes manifests (infra/k8s)

Production-shaped manifests for the whole platform in one namespace
(`pulsestream`), organized as a kustomize base under `base/`.
This is the K8s equivalent of `infra/docker/docker-compose.yml`; the Helm
chart in `infra/helm/pulsestream` covers only the app + Flink tier.

## Contents

| File | What it deploys |
|---|---|
| `base/namespace.yaml` | `pulsestream` namespace |
| `base/secrets.example.yaml` | EXAMPLE secret with placeholders (never real creds) |
| `base/kafka-statefulset.yaml` | single-node KRaft broker + headless + client service |
| `base/schema-registry.yaml` | Apicurio registry (Avro ccompat API) |
| `base/postgres-statefulset.yaml` | Postgres 16 (registry, quality, lineage, Iceberg catalog) |
| `base/minio-statefulset.yaml` | MinIO (Iceberg warehouse, checkpoints, MLflow artifacts) |
| `base/clickhouse-statefulset.yaml` | ClickHouse (realtime analytics) |
| `base/redis-deployment.yaml` | Redis (feature store hashes, realtime caches) |
| `base/trino-deployment.yaml` | Trino coordinator + inline catalog ConfigMap |
| `base/flink-deployment.yaml` | jobmanager Deployment + taskmanager StatefulSet + config |
| `base/api-deployment.yaml` | API Deployment + Service + HPA (2..6, CPU 70%) |
| `base/dashboard-deployment.yaml` | dashboard Deployment + Service |
| `base/ingress.yaml` | nginx ingress, TLS, api./app.pulsestream.local |
| `base/airflow-deployment.yaml` | Airflow webserver + scheduler (simplified) |
| `base/mlflow-deployment.yaml` | MLflow tracking server |
| `base/network-policies.yaml` | default-deny + explicit allow rules |

## Apply order

Kustomize applies everything in one shot:

```bash
kubectl apply -k infra/k8s/base
```

If you prefer manual ordering (e.g. to watch startup), apply in this order —
it mirrors the compose bootstrap profile order:

1. `namespace.yaml`
2. `secrets.example.yaml` (or your real secret management)
3. core data: `kafka-statefulset.yaml`, `schema-registry.yaml`,
   `postgres-statefulset.yaml`, `minio-statefulset.yaml`,
   `clickhouse-statefulset.yaml`, `redis-deployment.yaml`
4. `trino-deployment.yaml` (needs postgres + minio)
5. `flink-deployment.yaml` (needs kafka + minio)
6. app tier: `api-deployment.yaml`, `dashboard-deployment.yaml`, `ingress.yaml`
7. governance/ml: `airflow-deployment.yaml`, `mlflow-deployment.yaml`
8. `network-policies.yaml` (apply last so bootstrap is not blocked)

After the pods are up, run the same bootstrap scripts as compose
(topics, schemas, seed, iceberg-ddl, submit-flink) with the env contract
pointed at the cluster services — see `docs/RUNBOOK.md`.

## Image tagging and pushing

`pulsestream/api:latest` and `pulsestream/dashboard:latest` are placeholders.
Tag images immutably and push to your registry:

```bash
SHA=$(git rev-parse --short HEAD)

# API (Dockerfile builds api/ + shared/)
docker build -t <registry>/pulsestream/api:$SHA -f api/Dockerfile .
docker push <registry>/pulsestream/api:$SHA

# Dashboard (VITE_API_URL/VITE_WS_URL are build-time args; point them at
# the ingress host, e.g. https://api.pulsestream.local)
docker build -t <registry>/pulsestream/dashboard:$SHA \
  --build-arg VITE_API_URL=https://api.pulsestream.local \
  --build-arg VITE_WS_URL=wss://api.pulsestream.local \
  -f dashboard/Dockerfile .
docker push <registry>/pulsestream/dashboard:$SHA
```

Then update the image refs in `api-deployment.yaml` /
`dashboard-deployment.yaml` (or use `kustomize edit set image`). Never ship
`:latest` to production — an immutable tag (git SHA or semver) makes rollbacks
a one-line image change.

## Scaling notes

- **API**: HPA scales 2 -> 6 pods at 70% CPU. The API is stateless (the sink
  service buffers in Kafka), so scale-out is safe. For sustained > 2k
  events/sec, raise the request CPU to 500m and the HPA max to 10.
- **Flink taskmanagers**: each replica adds `taskmanager.numberOfTaskSlots`
  (4) slots. Scale `flink-taskmanager` replicas to add parallelism capacity;
  jobs keep exactly-once state via S3 checkpoints.
- **Kafka**: single node here. See below for the 3-broker path.
- **ClickHouse/Postgres**: single-replica StatefulSets; move to managed
  services (RDS, ClickHouse Cloud) or operators for HA before prod.

## How this differs from docker-compose

| Concern | compose | k8s |
|---|---|---|
| Flink checkpoints | `file:///opt/flink/checkpoints` (local volume) | `s3://pulse-stream/flink-checkpoints` (MinIO/S3; shared across pods) |
| Kafka | single KRaft node, host port 9094 | single node here; 3-broker via Strimzi or MSK for prod |
| Secrets | `.env` file | `pulsestream-secrets` object -> SOPS/Sealed Secrets |
| TLS/network | localhost only | ingress TLS + default-deny NetworkPolicies |
| Ports | host port map (see DATA_CONTRACTS section 11) | ClusterIP services; ingress for api/dashboard |
| Replication | `replication.factor=1` | set to 3 with the 3-broker path (`contracts/topics.yaml`) |

## 3-broker Kafka path

Two supported options (both keep the client contract `kafka:9092` in-cluster):

1. **Strimzi** (in-cluster): install the operator, replace
   `kafka-statefulset.yaml` with a `Kafka` CR: 3 brokers, JBOD persistent
   volumes, TLS listeners, `replication.factor=3`, `min.insync.replicas=2`.
2. **Amazon MSK** (managed): provision with `infra/terraform/aws/kafka.tf`,
   delete `kafka-statefulset.yaml`, and set `KAFKA_BOOTSTRAP_SERVERS` in the
   API/Flink configs to the MSK TLS bootstrap string.

In either case re-run `scripts/bootstrap_topics.py` so topics get
replication factor 3, and keep `acks=all`.

## Secrets

`secrets.example.yaml` is for first-boot only. Production: manage
`pulsestream-secrets` with SOPS (age or KMS) or Bitnami Sealed Secrets, remove
the example from `kustomization.yaml`, and rotate the JWT secret + all
passwords. See `docs/RUNBOOK.md` for the rotation procedure.
