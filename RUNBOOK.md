# Runbook: Splunk OTel Collector and node-exporter monitor

Owner: [team name] | Escalation: [Slack channel / on-call rota] | Last reviewed: [date]

## 1. What this is

`k8s_telemetry_monitor.py` watches two telemetry agents on a Kubernetes cluster and alerts when either goes down or degrades.

| Component | Why it matters |
|---|---|
| Splunk OTel Collector (agent DaemonSet, plus any cluster receiver or gateway) | If it stops, logs, metrics and traces stop reaching Splunk. Dashboards go blank and other alerts go silent. |
| Prometheus node-exporter (DaemonSet) | If it stops on a node, host metrics (CPU, memory, disk, network) for that node disappear from Prometheus. |

An alert fires after a problem is seen on 2 consecutive checks (default 60 seconds apart). It resolves automatically when the problem clears. Alerts arrive in the log, Slack (`SLACK_WEBHOOK_URL`) and PagerDuty (`PAGERDUTY_ROUTING_KEY`). Each message starts with the cluster name.

## 2. First five minutes (any alert)

1. Note the alert text. It names the component, namespace, pod and node.
2. Check that the cluster itself is healthy:
   ```
   kubectl get nodes
   kubectl get pods -A | grep -Ev 'Running|Completed'
   ```
3. Look at the agents:
   ```
   kubectl get ds,deploy,pods -A -l app=splunk-otel-collector -o wide
   kubectl get ds,pods -A -l app.kubernetes.io/name=prometheus-node-exporter -o wide
   ```
   Use your own selectors if you changed them (`--otel-selector`, `--node-exporter-selector`).
4. Describe and read logs for the pod named in the alert:
   ```
   kubectl -n <ns> describe pod <pod>
   kubectl -n <ns> logs <pod> --tail=200
   kubectl -n <ns> logs <pod> --previous      # if it restarted
   ```
5. If many nodes alert at once, suspect a cluster-wide cause (node outage, bad rollout, API server issue) before touching the agents.

## 3. Alert reference

The alert key shows what fired. `<comp>` is `splunk-otel` or `node-exporter`.

### Cluster and workload alerts

| Alert key | Severity | Meaning | What to do |
|---|---|---|---|
| `cluster/node/<node>/not-ready` | critical | A node is NotReady, so its agents are down too. | Treat as a node incident first: `kubectl describe node <node>`. Agents recover when the node does. |
| `<comp>/not-found` | critical | No DaemonSet, Deployment or pod matched the label selectors. | The agent may have been uninstalled, or labels changed. Check the Helm release, then fix the selectors or restore the release. |
| `<comp>/ds/<ns>/<name>/ready` | critical | DaemonSet has fewer ready pods than desired. | `kubectl -n <ns> get pods -l <labels> -o wide` to find the unready pods, then follow the pod alerts below. |
| `<comp>/ds/<ns>/<name>/none-scheduled` | warning | DaemonSet is scheduled on zero nodes. | Check node selectors, tolerations and taints in the chart values. |
| `<comp>/deploy/<ns>/<name>/ready` | critical if 0 ready, otherwise warning | Deployment (for example OTel gateway or cluster receiver) has too few ready replicas. | `kubectl -n <ns> rollout status deploy/<name>` and describe the pods. |

### Pod alerts

| Alert key | Severity | Meaning | What to do |
|---|---|---|---|
| `<comp>/pod/<ns>/<pod>/phase` | critical | Pod is Pending, Failed or Unknown. | Pending: `kubectl describe pod` for scheduling events (resources, taints, node selector). Failed or Evicted: check node disk or memory pressure. |
| `<comp>/pod/<ns>/<pod>/not-ready` | critical | Pod is Running but fails its readiness probe. | Read the logs. For OTel, check the config and the Splunk endpoint. For node-exporter, check for a port clash (section 5). |
| `<comp>/pod/<ns>/<pod>/<container>/waiting` | critical | CrashLoopBackOff, ImagePullBackOff, ErrImagePull or a container config error. | Image errors: check the image name, registry access and pull secret. CrashLoopBackOff: `logs --previous` for the crash reason, usually bad config. |
| `<comp>/pod/<ns>/<pod>/<container>/oom` | critical | A container was OOMKilled in the last 10 minutes. | Raise the memory limit in the chart values. For OTel, also check the `memory_limiter` settings and sudden spikes in telemetry volume. |
| `<comp>/pod/<ns>/<pod>/<container>/restarts` | warning | A container restarted since the last check. | Read `logs --previous`. One restart after a deploy is normal. Repeated restarts need a fix. |
| `<comp>/node/<node>/missing` | critical | A Ready node has no ready pod for this component. | Node-exporter or OTel agent is not running on that node. If the node is meant to be skipped (for example control plane), add `--exclude-nodes`. Otherwise check taints and tolerations, then the pod on that node. |

### Splunk OTel Collector probe alerts

| Alert key | Severity | Meaning | What to do |
|---|---|---|---|
| `splunk-otel/pod/<ref>/health` | critical | The collector's health check (port 13133) failed or returned something unexpected. | Check the logs. The collector may be stuck or starting. Restart the pod if it does not recover: `kubectl -n <ns> delete pod <pod>`. |
| `splunk-otel/pod/<ref>/metrics-endpoint` | warning | The collector's own metrics (port 8889) are unreachable. | Usually a config or port difference. Confirm the port in the chart values and set `--otel-metrics-port`. Not an outage by itself. |
| `splunk-otel/pod/<ref>/send_failed` | warning | Data is failing to reach Splunk (send failures are increasing). | Check the Splunk HEC endpoint, token and network path (section 4). |
| `splunk-otel/pod/<ref>/enqueue_failed` | warning | The exporter queue is full and dropping data. | Same as above. Splunk is slow or down, or the collector is undersized. |
| `splunk-otel/pod/<ref>/queue` | warning | The exporter queue is at least 80% full. | An early warning of the two alerts above. Check Splunk health and the collector's resources. |
| `splunk-otel/pod/<ref>/receiver_refused` | warning | The collector is refusing incoming data. | Check for overload or a memory limiter. Look at the pod's CPU and memory. |
| `splunk-otel/pod/<ref>/processor_refused` | warning | The memory limiter is refusing data. | Raise the memory limit or reduce telemetry volume. |

### node-exporter probe alerts

| Alert key | Severity | Meaning | What to do |
|---|---|---|---|
| `node-exporter/pod/<ref>/scrape` | critical | `/metrics` on port 9100 failed. | Check pod logs and the port (section 5). If it uses TLS or kube-rbac-proxy, run the monitor with `--node-exporter-scheme https`. |
| `node-exporter/pod/<ref>/content` | warning | `/metrics` responded but core metrics are missing. | Something other than node-exporter is answering on the port, or collectors are disabled. Check the pod args. |
| `node-exporter/pod/<ref>/collectors` | warning | One or more node-exporter collectors are failing (named in the alert). | Check the pod logs for that collector. Usually a missing host mount or permission. |

### Monitor alert

| Alert key | Severity | Meaning | What to do |
|---|---|---|---|
| `monitor/kube-api` | critical | The monitor could not query the Kubernetes API three times in a row. | Check the API server, the monitor's service account and RBAC (`k8s-rbac.yaml`), and the monitor pod's logs. **While this alert is active the other checks are not running.** |

## 4. Splunk OTel Collector: sending failures

1. Look for the export error in the collector logs:
   ```
   kubectl -n <ns> logs <pod> --tail=200 | grep -iE 'error|failed|dropping|401|403|timeout'
   ```
2. Typical causes:
   - Splunk HEC endpoint down or unreachable (network policy, DNS, firewall).
   - Wrong or expired HEC token (HTTP 401 or 403).
   - Splunk indexer slow or at capacity (timeouts, full queue).
   - Collector undersized for current volume.
3. Test the path from inside the cluster, using your HEC host:
   ```
   kubectl -n <ns> exec <pod> -- wget -qO- --no-check-certificate https://<hec-host>:8088/services/collector/health
   ```
   (If the image has no `wget`, run a temporary debug pod in the same namespace.)
4. Check the collector's own view of its health, without the monitor:
   ```
   kubectl get --raw "/api/v1/namespaces/<ns>/pods/<pod>:13133/proxy/"
   kubectl get --raw "/api/v1/namespaces/<ns>/pods/<pod>:8889/proxy/metrics" | grep -E 'queue|failed|refused'
   ```
5. Fix the cause. Data in a full queue may already be lost, so tell the Splunk and dashboard owners that a gap exists, with start and end times.

## 5. node-exporter: pod down or not scraping

1. Is the pod running on that node?
   ```
   kubectl -n <ns> get pods -l app.kubernetes.io/name=prometheus-node-exporter -o wide | grep <node>
   ```
2. If the pod is stuck or crashing, a common cause is port 9100 already in use, because node-exporter often runs with host networking. Check on the node:
   ```
   ss -ltnp | grep 9100
   ```
3. If the pod is Pending on a tainted node, add the toleration in the chart values.
4. Test the endpoint directly:
   ```
   kubectl get --raw "/api/v1/namespaces/<ns>/pods/<pod>:9100/proxy/metrics" | head
   ```
   With TLS: use `https:<pod>:9100` in the path.
5. Check whether Prometheus itself still sees the target (Status > Targets), since the monitor checks the pod and not the Prometheus scrape.

## 6. Planned maintenance

- Node drains and upgrades will trigger node and pod alerts after two checks. Before planned work, either set a PagerDuty maintenance window or stop the monitor Deployment (`kubectl -n telemetry-monitor scale deploy/telemetry-monitor --replicas=0`).
- Scale it back to 1 afterwards and confirm a clean run (section 7).

## 7. Verify the monitor works

```
python3 k8s_telemetry_monitor.py --once            # prints findings, exit code 0 = healthy, 2 = problems
python3 k8s_telemetry_monitor.py --once --json     # machine-readable
kubectl -n telemetry-monitor logs deploy/telemetry-monitor --tail=50
```

A healthy cycle logs `Cycle done: 0 finding(s), 0 active alert(s)`.

To test alerting safely in a non-production cluster, scale the node-exporter DaemonSet down or cordon and delete one agent pod, then confirm an alert arrives after about two minutes and resolves after recovery.

## 8. Tuning

| Setting | Flag | Default | When to change |
|---|---|---|---|
| Check interval | `--interval` | 60s | Lower for faster detection, higher for large clusters. |
| Checks before alerting | `--for` | 2 | Raise to reduce noise from brief blips. |
| Reminder interval | `--repeat-interval` | 3600s | Lower for ongoing incidents. |
| Restart sensitivity | `--restart-threshold` | 1 | Raise if single restarts are too noisy. |
| Nodes to ignore | `--exclude-nodes` | none | Regex, for example `control-plane|gpu`. |
| Probes | `--skip-probes` | off | Use if the monitor has no `pods/proxy` permission. |

## 9. Limits to know about

- It checks the agents and their own metrics. It does not prove that data is arriving in Splunk or that Prometheus is scraping. Pair it with a Splunk search or a Prometheus `up` alert for that.
- If the monitor pod itself is down, nobody is alerted. Add an external check (for example a dead man's switch heartbeat) if that matters.
- Counters are tracked in memory. A monitor restart resets the baseline, so one cycle will not report increases.

## 10. Escalate when

- Telemetry is missing across several nodes or the whole cluster for more than 15 minutes.
- Splunk is confirmed down or rejecting data and you cannot fix it.
- A critical alert persists after the steps above.

Escalate to: [team or rota]. Include the cluster name, the alert keys, the start time, and what you tried.
