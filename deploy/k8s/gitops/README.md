# GitOps and secrets (production-oriented)

## GitOps

Recommended pattern:

1. Keep **Kustomize** (or Helm) manifests in a Git repository the cluster can read.
2. Use **Argo CD** or **Flux** to reconcile `deploy/k8s/overlays/production` (or a dedicated env repo) to the cluster.
3. Protect the `main` branch and use PR checks (this repo’s CI) before merge.

The GitHub Actions workflow in `.github/workflows/ci.yml` builds images and binaries; add a separate workflow or Argo CD Image Updater to roll out new tags after merge.

## Secrets

Do **not** commit real credentials. Options:

- **External Secrets Operator** — syncs from AWS Secrets Manager, GCP Secret Manager, or Vault into Kubernetes `Secret` objects.
- **HashiCorp Vault** with the Vault Agent Injector or CSI provider.
- **Sealed Secrets** — encrypt secrets for Git storage; decrypt only in-cluster.

Examples in `deploy/k8s/base/secrets-example.yaml` are templates only. Replace manual `kubectl create secret` in production with one of the above.

## TLS for the gateway

Production overlay includes `api-gateway-ingress.yaml`. Create a TLS secret and reference it from the Ingress (see `deploy/k8s/README.md`).
