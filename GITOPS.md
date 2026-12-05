# GitOps setup: GitHub Actions + Argo CD

## How it works

```
 developer PR ──► ci.yml (tests, render manifests, build image)
        │
   merge to main
        ▼
 release.yml:  test ─► build image ─► push ghcr.io/<owner>/<repo>/k8s-telemetry-monitor:sha-<commit>
                                          │
                                          └─► commit new tag to deploy/overlays/dev  ("[skip ci]")
                                                         │
                          Argo CD (watches the repo) ◄───┘  syncs DEV automatically

 promote.yml (manual, pick a tag already running in dev)
        └─► opens a PR changing deploy/overlays/prod ─► you review and merge ─► Argo CD syncs PROD
```

GitHub Actions never touches the cluster. It only builds the image and changes a tag in Git. Argo CD pulls from Git and applies it. Git is the record of what runs where.

## Repo layout

| Path | Purpose |
|---|---|
| `k8s_telemetry_monitor.py`, `requirements*.txt`, `test_*.py` | The monitor and its tests |
| `Dockerfile` | Builds the image (non-root, user 65532) |
| `.github/workflows/ci.yml` | On pull requests: unit tests, render both overlays, test-build the image |
| `.github/workflows/release.yml` | On merge to `main`: build and push the image, then point the dev overlay at it |
| `.github/workflows/promote.yml` | Manual: open a PR that moves prod to a chosen image tag |
| `deploy/base/` | Namespace, RBAC and Deployment |
| `deploy/overlays/dev`, `prod` | Per-environment image tag and monitor arguments (cluster name, node exclusions) |
| `argocd/` | AppProject and the two Applications |
| `k8s-rbac.yaml` | The standalone, non-GitOps install (kept for manual use) |

## One-time setup

### 1. Put the code in a GitHub repository
Push this folder as the repository root. The workflows must sit at `.github/workflows/` in the repo root.

### 2. Replace the placeholders
```
OWNER/REPO   -> your GitHub org/user and repository name (lowercase), for example acme/telemetry-monitor
prod-cluster.example.com -> your prod cluster URL as registered in Argo CD
```
```
grep -rl "OWNER/REPO" . | xargs sed -i 's#OWNER/REPO#acme/telemetry-monitor#g'
```
Files affected: `deploy/base/deployment.yaml`, both overlays, and the three files in `argocd/`. Container image names must be lowercase.

### 3. GitHub repository settings
- **Actions > General > Workflow permissions:** the workflows request the permissions they need per job. If your organisation restricts them, allow read and write.
- **Allow GitHub Actions to create and approve pull requests:** needed by `promote.yml`.
- **Branch protection on `main`:** `release.yml` pushes the dev tag commit straight to `main`. If `main` requires pull requests, either let `github-actions[bot]` bypass the rule or change that step to open a PR.
- **Environments (optional):** add a `production` environment with required reviewers if you want an approval gate in addition to the PR review.

### 4. Image registry access
The image is pushed to GitHub Container Registry using the built-in `GITHUB_TOKEN`, so no extra secret is needed to push.

If the package is private, the cluster needs a pull secret:
```
kubectl -n telemetry-monitor create secret docker-registry ghcr-pull \
  --docker-server=ghcr.io --docker-username=<user> --docker-password=<PAT with read:packages>
```
then uncomment `imagePullSecrets` in `deploy/base/deployment.yaml`. Making the package public avoids this.

### 5. Argo CD access to the repo and cluster
```
argocd repo add https://github.com/<owner>/<repo>.git --username git --password <token with repo read>
argocd cluster add <kube-context-of-prod-cluster>        # only for clusters other than the one Argo CD runs in
```

### 6. Create the Argo CD project and applications
```
kubectl apply -n argocd -f argocd/project.yaml
kubectl apply -n argocd -f argocd/application-dev.yaml
kubectl apply -n argocd -f argocd/application-prod.yaml   # when you are ready for prod
```

### 7. Create the alerting secret (kept out of Git)
```
kubectl -n telemetry-monitor create secret generic telemetry-monitor \
  --from-literal=slack-webhook-url='https://hooks.slack.com/...' \
  --from-literal=pagerduty-routing-key='<routing key>'
```
Both keys are optional. For a fully GitOps approach, manage this secret with Sealed Secrets, External Secrets or Vault instead of creating it by hand. Argo CD will not delete a secret it does not track.

### 8. Run the first release
Merge a change to `k8s_telemetry_monitor.py` (or run the workflow once after adding a trivial change). Watch:
```
GitHub Actions: Release workflow green, new commit "chore(dev): deploy sha-xxxxxxx"
argocd app get telemetry-monitor-dev          # Synced / Healthy
kubectl -n telemetry-monitor logs deploy/telemetry-monitor --tail=20
```
A healthy start logs `Cycle done: 0 finding(s), 0 active alert(s)`.

## Day-to-day

**Ship a change:** open a PR, let `ci.yml` pass, merge. Dev updates within a few minutes.

**Promote to prod:** after the tag has run well in dev, go to Actions > Promote to prod > Run workflow, enter the tag (for example `sha-1a2b3c4`). Review and merge the PR it opens. Argo CD syncs prod.

**Roll back:** revert the Git commit that changed `newTag` (or run Promote again with the previous tag). With `selfHeal` on, a manual `argocd app rollback` will be undone, so always roll back through Git.

**Faster syncs:** Argo CD polls Git every three minutes by default. Add a GitHub webhook pointing to `https://<argocd-host>/api/webhook` for near-instant syncs.

**More clusters:** create one Application per cluster, each pointing at its own overlay. For many clusters, use an ApplicationSet with a cluster generator.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `ImagePullBackOff` | Private package without a pull secret (step 4), or `OWNER/REPO` not replaced, or the tag was never pushed. |
| App stuck `OutOfSync` on the Namespace | The AppProject does not allow cluster-scoped kinds; re-apply `argocd/project.yaml`. |
| `release.yml` fails on `git push` | Branch protection on `main` (step 3). |
| `promote.yml` cannot create a PR | Enable the pull request permission in step 3. |
| `promote.yml` says image not found | The tag does not exist in GHCR; copy it from the Release run or the package page. |
| Argo CD cannot render the app | Run `kubectl kustomize deploy/overlays/dev` locally to see the error. |
| Monitor pod runs but nothing is checked | Check its logs; `monitor/kube-api` alerts mean RBAC or API access is failing (see RUNBOOK.md). |

## Hardening to consider
- Pin third-party actions to full commit SHAs instead of version tags.
- Add image signing (cosign) and an Argo CD or admission policy that only allows signed images.
- Add a scheduled workflow that rebuilds the image weekly to pick up base image security fixes.
