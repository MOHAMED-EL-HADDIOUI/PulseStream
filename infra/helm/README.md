# PulseStream Helm chart (infra/helm/pulsestream)

Deploys the **app tier + Flink**: API (with HPA), dashboard, Flink
jobmanager/taskmanager, shared env ConfigMap and an optional ingress.

It is deliberately scoped: **data services are NOT in this chart**. Kafka,
Schema Registry, Postgres, MinIO, ClickHouse, Redis, Trino, Airflow and
MLflow come from the manifests in `infra/k8s/base` (or managed services such
as MSK/RDS — see `infra/terraform/aws`). This keeps the chart honest: the
app tier is what changes often and scales horizontally; the data tier needs
storage classes, backups and operators of its own.

## Install

```bash
# 1. Data tier first (if running in-cluster):
kubectl apply -k infra/k8s/base

# 2. Make sure the secret exists (see infra/k8s/base/secrets.example.yaml
#    for the required keys; never commit real values).

# 3. App tier:
helm install pulsestream infra/helm/pulsestream \
  -n pulsestream --create-namespace
```

## Upgrade

```bash
helm upgrade pulsestream infra/helm/pulsestream -n pulsestream \
  --set api.image.tag=<git-sha> --set dashboard.image.tag=<git-sha>
```

## Key values (values.yaml)

| Value | Meaning | Default |
|---|---|---|
| `env.*` | non-secret connection settings (env contract, DATA_CONTRACTS section 12) | compose-parity hosts |
| `existingSecret` | secret with passwords/JWT/AWS keys | `pulsestream-secrets` |
| `api.image.*`, `api.replicaCount`, `api.resources` | API workload | `pulsestream/api:latest`, 2 |
| `api.autoscaling` | HPA 2..6 at 70% CPU | enabled |
| `dashboard.*` | dashboard workload | `pulsestream/dashboard:latest`, 2 |
| `flink.jobmanager/taskmanager` | Flink session cluster | 1 JM, 2 TM, 4 slots each |
| `flink.config.*` | FLINK_PROPERTIES (checkpoint dirs, intervals) | s3 checkpoints |
| `ingress.*` | nginx ingress for api/dashboard hosts | disabled |

## Ports / service names

Matches the compose contract: API 8002, dashboard 3000, Flink UI 8081.
Services are named `<release>-pulsestream-api`, `-dashboard`,
`-flink-jobmanager`, `-flink-taskmanager`. If your data-tier manifests use
bare service names (e.g. `kafka:9092`), the defaults in `env` already match.

## Validate without a cluster

```bash
helm lint infra/helm/pulsestream
helm template pulsestream infra/helm/pulsestream > /tmp/rendered.yaml
```
