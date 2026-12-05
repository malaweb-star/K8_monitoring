#!/usr/bin/env python3
"""
Monitor the Splunk OpenTelemetry Collector and Prometheus node-exporter on a
Kubernetes cluster, and alert when either goes down or degrades.

What it checks, per component:
  * DaemonSet / Deployment health (desired vs ready replicas)
  * Pod health: phase, readiness, CrashLoopBackOff / ImagePullBackOff, recent
    OOMKilled, and new restarts since the last cycle
  * Node coverage: every Ready node has a Running, ready pod (DaemonSet pods)
  * Live probes through the Kubernetes API server pod proxy (no pod IP access
    needed, so it works from your laptop or from inside the cluster):
      - Splunk OTel: health_check endpoint, plus its internal metrics
        (export failures, refused data, queue pressure)
      - node-exporter: /metrics content and failing collectors

Alerting: log lines always. Optional Slack webhook and PagerDuty Events v2.
Alerts fire only after a problem persists for N cycles (--for) and send a
resolve message when it clears.

Requirements:  pip install kubernetes requests
RBAC:          see k8s-rbac.yaml (needs get/list on pods, nodes, daemonsets,
               deployments and get on pods/proxy)

Examples:
  python3 k8s_telemetry_monitor.py --once
  python3 k8s_telemetry_monitor.py --interval 60 --cluster-name prod-syd
  SLACK_WEBHOOK_URL=https://hooks.slack.com/... python3 k8s_telemetry_monitor.py
"""

import argparse
import json
import logging
import os
import re
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import requests
from kubernetes import client, config

LOG = logging.getLogger("k8s-telemetry-monitor")

BAD_WAITING_REASONS = {
    "CrashLoopBackOff",
    "ImagePullBackOff",
    "ErrImagePull",
    "CreateContainerConfigError",
    "CreateContainerError",
    "InvalidImageName",
    "RunContainerError",
}


# --------------------------------------------------------------------------
# Data structures
# --------------------------------------------------------------------------
@dataclass
class Finding:
    key: str          # unique and stable, used for de-duplication
    severity: str     # "critical" or "warning"
    component: str    # "splunk-otel" or "node-exporter"
    summary: str


@dataclass
class Config:
    namespace: str = ""
    otel_selectors: list = field(default_factory=list)
    node_exporter_selectors: list = field(default_factory=list)
    exclude_nodes: str = ""
    otel_require_node_coverage: bool = True
    restart_threshold: int = 1
    oom_lookback_seconds: int = 600
    skip_probes: bool = False
    probe_timeout: int = 10
    otel_health_port: int = 13133
    otel_metrics_port: int = 8889
    node_exporter_port: int = 9100
    node_exporter_scheme: str = ""
    queue_usage_threshold: float = 0.8


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def condition_true(conditions, cond_type):
    for cond in conditions or []:
        if cond.type == cond_type:
            return cond.status == "True"
    return False


def pod_is_ready(pod):
    return pod.status.phase == "Running" and condition_true(pod.status.conditions, "Ready")


def owned_by(pod, kind):
    return any(ref.kind == kind for ref in (pod.metadata.owner_references or []))


def pod_ref(pod):
    return f"{pod.metadata.namespace}/{pod.metadata.name}"


def parse_prometheus_text(text):
    """Parse Prometheus exposition text into (name, labels_dict, value) tuples."""
    samples = []
    line_re = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([^\s]+)")
    label_re = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = line_re.match(line)
        if not match:
            continue
        name, raw_labels, raw_value = match.groups()
        try:
            value = float(raw_value)
        except ValueError:
            continue
        labels = dict(label_re.findall(raw_labels or ""))
        samples.append((name, labels, value))
    return samples


def sum_metric(samples, name_regex):
    pattern = re.compile(name_regex)
    return sum(v for n, _, v in samples if pattern.match(n))


# --------------------------------------------------------------------------
# Kubernetes data collection
# --------------------------------------------------------------------------
class KubeCollector:
    def __init__(self, cfg, kubeconfig=None, context=None):
        self.cfg = cfg
        if kubeconfig or not os.getenv("KUBERNETES_SERVICE_HOST"):
            config.load_kube_config(config_file=kubeconfig, context=context)
        else:
            config.load_incluster_config()
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()

    def _list(self, fn_all, fn_ns, selector):
        if self.cfg.namespace:
            return fn_ns(self.cfg.namespace, label_selector=selector).items
        return fn_all(label_selector=selector).items

    def _merged(self, fn_all, fn_ns, selectors):
        seen, out = set(), []
        for selector in selectors:
            for obj in self._list(fn_all, fn_ns, selector):
                if obj.metadata.uid not in seen:
                    seen.add(obj.metadata.uid)
                    out.append(obj)
        return out

    def pods(self, selectors):
        return self._merged(
            self.core.list_pod_for_all_namespaces, self.core.list_namespaced_pod, selectors
        )

    def daemonsets(self, selectors):
        return self._merged(
            self.apps.list_daemon_set_for_all_namespaces,
            self.apps.list_namespaced_daemon_set,
            selectors,
        )

    def deployments(self, selectors):
        return self._merged(
            self.apps.list_deployment_for_all_namespaces,
            self.apps.list_namespaced_deployment,
            selectors,
        )

    def nodes(self):
        return self.core.list_node().items

    def proxy_get(self, pod, port, path, scheme=""):
        """GET through the API server pod proxy. Returns response text."""
        target = f"{scheme}:{pod.metadata.name}:{port}" if scheme else f"{pod.metadata.name}:{port}"
        namespace = pod.metadata.namespace
        timeout = self.cfg.probe_timeout
        if path in ("", "/"):
            return self.core.connect_get_namespaced_pod_proxy(
                target, namespace, _request_timeout=timeout
            )
        return self.core.connect_get_namespaced_pod_proxy_with_path(
            target, namespace, path.lstrip("/"), _request_timeout=timeout
        )


# --------------------------------------------------------------------------
# Checks (pure functions, easy to test)
# --------------------------------------------------------------------------
def check_workloads(component, daemonsets, deployments, pods):
    findings = []
    if not daemonsets and not deployments and not pods:
        findings.append(
            Finding(
                f"{component}/not-found",
                "critical",
                component,
                "No DaemonSet, Deployment or pod matched the configured label selectors",
            )
        )
        return findings

    for ds in daemonsets:
        desired = ds.status.desired_number_scheduled or 0
        ready = ds.status.number_ready or 0
        name = f"{ds.metadata.namespace}/{ds.metadata.name}"
        if desired == 0:
            findings.append(
                Finding(f"{component}/ds/{name}/none-scheduled", "warning", component,
                        f"DaemonSet {name} is not scheduled on any node")
            )
        elif ready < desired:
            findings.append(
                Finding(f"{component}/ds/{name}/ready", "critical", component,
                        f"DaemonSet {name}: {ready}/{desired} pods ready")
            )

    for dep in deployments:
        desired = dep.spec.replicas if dep.spec.replicas is not None else 1
        ready = dep.status.ready_replicas or 0
        name = f"{dep.metadata.namespace}/{dep.metadata.name}"
        if desired > 0 and ready < desired:
            sev = "critical" if ready == 0 else "warning"
            findings.append(
                Finding(f"{component}/deploy/{name}/ready", sev, component,
                        f"Deployment {name}: {ready}/{desired} replicas ready")
            )
    return findings


def check_pods(component, pods, state, cfg, now=None):
    findings = []
    now = now or datetime.now(timezone.utc)
    restarts_seen = state.setdefault("restarts", {})

    for pod in pods:
        ref = pod_ref(pod)
        node = pod.spec.node_name or "unscheduled"
        phase = pod.status.phase

        if phase != "Running":
            if phase == "Succeeded":
                continue
            findings.append(
                Finding(f"{component}/pod/{ref}/phase", "critical", component,
                        f"Pod {ref} on {node} is {phase}"
                        + (f" ({pod.status.reason})" if pod.status.reason else ""))
            )
        elif not pod_is_ready(pod):
            findings.append(
                Finding(f"{component}/pod/{ref}/not-ready", "critical", component,
                        f"Pod {ref} on {node} is Running but not Ready")
            )

        for cs in pod.status.container_statuses or []:
            waiting = cs.state.waiting if cs.state else None
            if waiting and waiting.reason in BAD_WAITING_REASONS:
                findings.append(
                    Finding(f"{component}/pod/{ref}/{cs.name}/waiting", "critical", component,
                            f"Container {cs.name} in {ref} on {node}: {waiting.reason}")
                )

            last = cs.last_state.terminated if cs.last_state else None
            if last and last.reason == "OOMKilled" and last.finished_at:
                age = (now - last.finished_at).total_seconds()
                if age <= cfg.oom_lookback_seconds:
                    findings.append(
                        Finding(f"{component}/pod/{ref}/{cs.name}/oom", "critical", component,
                                f"Container {cs.name} in {ref} was OOMKilled {int(age)}s ago; "
                                "raise the memory limit or tune the memory_limiter")
                    )

            rkey = f"{pod.metadata.uid}/{cs.name}"
            previous = restarts_seen.get(rkey)
            restarts_seen[rkey] = cs.restart_count
            if previous is not None and cs.restart_count - previous >= cfg.restart_threshold:
                findings.append(
                    Finding(f"{component}/pod/{ref}/{cs.name}/restarts", "warning", component,
                            f"Container {cs.name} in {ref} restarted "
                            f"{cs.restart_count - previous} time(s) since last check "
                            f"(total {cs.restart_count})")
                )
    return findings


def check_node_coverage(component, nodes, pods, cfg, daemonset_only=False):
    """Every Ready node (minus exclusions) should have a ready pod of this component."""
    findings = []
    exclude = re.compile(cfg.exclude_nodes) if cfg.exclude_nodes else None
    covered = set()
    for pod in pods:
        if daemonset_only and not owned_by(pod, "DaemonSet"):
            continue
        if pod.spec.node_name and pod_is_ready(pod):
            covered.add(pod.spec.node_name)

    for node in nodes:
        name = node.metadata.name
        if exclude and exclude.search(name):
            continue
        if not condition_true(node.status.conditions, "Ready"):
            continue  # a NotReady node is a separate alert
        if name not in covered:
            findings.append(
                Finding(f"{component}/node/{name}/missing", "critical", component,
                        f"Node {name} has no ready {component} pod")
            )
    return findings


def check_node_ready(nodes, cfg):
    findings = []
    exclude = re.compile(cfg.exclude_nodes) if cfg.exclude_nodes else None
    for node in nodes:
        name = node.metadata.name
        if exclude and exclude.search(name):
            continue
        if not condition_true(node.status.conditions, "Ready"):
            findings.append(
                Finding(f"cluster/node/{name}/not-ready", "critical", "cluster",
                        f"Node {name} is NotReady, so its telemetry agents are unavailable")
            )
    return findings


def evaluate_otel_metrics(text, ref, state, cfg):
    """Evaluate the collector's own telemetry (default port 8889)."""
    findings = []
    samples = parse_prometheus_text(text)
    counters = state.setdefault("counters", {})

    watched = {
        "send_failed": (r"^otelcol_exporter_send_failed_.*",
                        "exporter send failures (data not reaching Splunk)"),
        "enqueue_failed": (r"^otelcol_exporter_enqueue_failed_.*",
                           "exporter queue is full and dropping data"),
        "receiver_refused": (r"^otelcol_receiver_refused_.*",
                             "receiver refusing data"),
        "processor_refused": (r"^otelcol_processor_refused_.*",
                              "processor (memory_limiter) refusing data"),
    }
    for name, (regex, meaning) in watched.items():
        total = sum_metric(samples, regex)
        ckey = f"{ref}/{name}"
        previous = counters.get(ckey)
        counters[ckey] = total
        if previous is not None and total > previous:
            findings.append(
                Finding(f"splunk-otel/pod/{ref}/{name}", "warning", "splunk-otel",
                        f"{ref}: {meaning} (+{int(total - previous)} since last check)")
            )

    queue_size = sum_metric(samples, r"^otelcol_exporter_queue_size$")
    queue_cap = sum_metric(samples, r"^otelcol_exporter_queue_capacity$")
    if queue_cap > 0 and queue_size / queue_cap >= cfg.queue_usage_threshold:
        findings.append(
            Finding(f"splunk-otel/pod/{ref}/queue", "warning", "splunk-otel",
                    f"{ref}: exporter queue {int(queue_size)}/{int(queue_cap)} "
                    f"({queue_size / queue_cap:.0%} full); Splunk may be slow or unreachable")
        )
    return findings


def evaluate_node_exporter_text(text, ref):
    findings = []
    samples = parse_prometheus_text(text)
    names = {n for n, _, _ in samples}
    if "node_exporter_build_info" not in names or "node_cpu_seconds_total" not in names:
        findings.append(
            Finding(f"node-exporter/pod/{ref}/content", "warning", "node-exporter",
                    f"{ref}: /metrics responded but core node-exporter metrics are missing")
        )
    failed = sorted(
        {labels.get("collector", "?")
         for n, labels, v in samples if n == "node_scrape_collector_success" and v == 0}
    )
    if failed:
        findings.append(
            Finding(f"node-exporter/pod/{ref}/collectors", "warning", "node-exporter",
                    f"{ref}: failing collectors: {', '.join(failed)}")
        )
    return findings


# --------------------------------------------------------------------------
# Probes (use the API server pod proxy)
# --------------------------------------------------------------------------
def probe_otel(collector, pods, state, cfg):
    findings = []
    for pod in pods:
        if not pod_is_ready(pod):
            continue
        ref = pod_ref(pod)
        try:
            body = collector.proxy_get(pod, cfg.otel_health_port, "/")
            if "available" not in str(body).lower() and "ok" not in str(body).lower():
                findings.append(
                    Finding(f"splunk-otel/pod/{ref}/health", "critical", "splunk-otel",
                            f"{ref}: health_check returned an unexpected response")
                )
        except Exception as exc:  # noqa: BLE001
            findings.append(
                Finding(f"splunk-otel/pod/{ref}/health", "critical", "splunk-otel",
                        f"{ref}: health_check on port {cfg.otel_health_port} failed: {short(exc)}")
            )
            continue
        try:
            text = collector.proxy_get(pod, cfg.otel_metrics_port, "/metrics")
            findings.extend(evaluate_otel_metrics(str(text), ref, state, cfg))
        except Exception as exc:  # noqa: BLE001
            findings.append(
                Finding(f"splunk-otel/pod/{ref}/metrics-endpoint", "warning", "splunk-otel",
                        f"{ref}: internal metrics on port {cfg.otel_metrics_port} "
                        f"unreachable: {short(exc)}")
            )
    return findings


def probe_node_exporter(collector, pods, cfg):
    findings = []
    for pod in pods:
        if not pod_is_ready(pod):
            continue
        ref = pod_ref(pod)
        try:
            text = collector.proxy_get(
                pod, cfg.node_exporter_port, "/metrics", scheme=cfg.node_exporter_scheme
            )
            findings.extend(evaluate_node_exporter_text(str(text), ref))
        except Exception as exc:  # noqa: BLE001
            findings.append(
                Finding(f"node-exporter/pod/{ref}/scrape", "critical", "node-exporter",
                        f"{ref}: /metrics on port {cfg.node_exporter_port} failed: {short(exc)}")
            )
    return findings


def short(exc, limit=160):
    text = str(exc).replace("\n", " ")
    return text if len(text) <= limit else text[: limit - 3] + "..."


# --------------------------------------------------------------------------
# One full monitoring cycle
# --------------------------------------------------------------------------
def run_cycle(collector, cfg, state):
    nodes = collector.nodes()
    findings = check_node_ready(nodes, cfg)

    # Splunk OTel Collector
    otel_pods = collector.pods(cfg.otel_selectors)
    findings += check_workloads(
        "splunk-otel",
        collector.daemonsets(cfg.otel_selectors),
        collector.deployments(cfg.otel_selectors),
        otel_pods,
    )
    findings += check_pods("splunk-otel", otel_pods, state.setdefault("splunk-otel", {}), cfg)
    if cfg.otel_require_node_coverage:
        findings += check_node_coverage("splunk-otel", nodes, otel_pods, cfg, daemonset_only=True)
    if not cfg.skip_probes:
        findings += probe_otel(collector, otel_pods, state.setdefault("otel-probe", {}), cfg)

    # node-exporter
    ne_pods = collector.pods(cfg.node_exporter_selectors)
    findings += check_workloads(
        "node-exporter", collector.daemonsets(cfg.node_exporter_selectors), [], ne_pods
    )
    findings += check_pods("node-exporter", ne_pods, state.setdefault("node-exporter", {}), cfg)
    findings += check_node_coverage("node-exporter", nodes, ne_pods, cfg)
    if not cfg.skip_probes:
        findings += probe_node_exporter(collector, ne_pods, cfg)

    return findings


# --------------------------------------------------------------------------
# Alert tracking and notification
# --------------------------------------------------------------------------
class AlertTracker:
    """Fire after `for_cycles` consecutive detections, resolve when cleared."""

    def __init__(self, for_cycles=2, repeat_interval=3600):
        self.for_cycles = max(1, for_cycles)
        self.repeat_interval = repeat_interval
        self.pending = {}
        self.active = {}  # key -> {"finding": Finding, "last_notified": float}

    def update(self, findings, now=None):
        now = now if now is not None else time.time()
        current = {f.key: f for f in findings}
        fire, repeat, resolve = [], [], []

        for key, finding in current.items():
            self.pending[key] = self.pending.get(key, 0) + 1
            if key in self.active:
                self.active[key]["finding"] = finding
                if now - self.active[key]["last_notified"] >= self.repeat_interval:
                    self.active[key]["last_notified"] = now
                    repeat.append(finding)
            elif self.pending[key] >= self.for_cycles:
                self.active[key] = {"finding": finding, "last_notified": now}
                fire.append(finding)

        for key in list(self.pending):
            if key not in current:
                del self.pending[key]
        for key in list(self.active):
            if key not in current:
                resolve.append(self.active.pop(key)["finding"])
        return fire, repeat, resolve


class Notifier:
    PD_SEVERITY = {"critical": "critical", "warning": "warning"}

    def __init__(self, cluster, slack_url=None, pagerduty_key=None):
        self.cluster = cluster
        self.slack_url = slack_url
        self.pagerduty_key = pagerduty_key

    def notify(self, event, finding):
        icon = {"fire": "FIRING", "repeat": "STILL FIRING", "resolve": "RESOLVED"}[event]
        line = f"[{icon}] [{finding.severity}] [{self.cluster}] {finding.summary}"
        (LOG.error if event != "resolve" and finding.severity == "critical" else LOG.warning)(line)
        if self.slack_url:
            self._slack(line)
        if self.pagerduty_key and event != "repeat":
            self._pagerduty(event, finding)

    def _slack(self, text):
        try:
            requests.post(self.slack_url, json={"text": text}, timeout=10).raise_for_status()
        except Exception as exc:  # noqa: BLE001
            LOG.error("Slack notification failed: %s", short(exc))

    def _pagerduty(self, event, finding):
        body = {
            "routing_key": self.pagerduty_key,
            "event_action": "trigger" if event == "fire" else "resolve",
            "dedup_key": f"{self.cluster}/{finding.key}",
        }
        if event == "fire":
            body["payload"] = {
                "summary": f"[{self.cluster}] {finding.summary}"[:1000],
                "source": self.cluster,
                "severity": self.PD_SEVERITY.get(finding.severity, "warning"),
                "component": finding.component,
            }
        try:
            requests.post(
                "https://events.pagerduty.com/v2/enqueue", json=body, timeout=10
            ).raise_for_status()
        except Exception as exc:  # noqa: BLE001
            LOG.error("PagerDuty notification failed: %s", short(exc))


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Monitor Splunk OTel Collector and node-exporter on Kubernetes",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--kubeconfig", help="Path to kubeconfig (default: in-cluster or ~/.kube/config)")
    p.add_argument("--context", help="kubeconfig context to use")
    p.add_argument("--cluster-name", default=os.getenv("CLUSTER_NAME", ""),
                   help="Name shown in alerts (default: context or 'kubernetes')")
    p.add_argument("--namespace", default="", help="Limit to one namespace (default: all)")
    p.add_argument("--otel-selector", action="append",
                   help="Label selector for the Splunk OTel Collector (repeatable)")
    p.add_argument("--node-exporter-selector", action="append",
                   help="Label selector for node-exporter (repeatable)")
    p.add_argument("--exclude-nodes", default="",
                   help="Regex of node names to ignore for coverage checks (e.g. control-plane)")
    p.add_argument("--no-otel-node-coverage", action="store_true",
                   help="Do not require an OTel agent pod on every node")
    p.add_argument("--interval", type=int, default=60, help="Seconds between checks")
    p.add_argument("--for", dest="for_cycles", type=int, default=2,
                   help="Consecutive failing checks before alerting")
    p.add_argument("--repeat-interval", type=int, default=3600,
                   help="Seconds between reminders for an ongoing alert")
    p.add_argument("--restart-threshold", type=int, default=1,
                   help="New container restarts per cycle that trigger a warning")
    p.add_argument("--skip-probes", action="store_true",
                   help="Skip live HTTP probes (only check Kubernetes state)")
    p.add_argument("--probe-timeout", type=int, default=10, help="Probe timeout in seconds")
    p.add_argument("--otel-health-port", type=int, default=13133)
    p.add_argument("--otel-metrics-port", type=int, default=8889)
    p.add_argument("--node-exporter-port", type=int, default=9100)
    p.add_argument("--node-exporter-scheme", default="", choices=["", "http", "https"],
                   help="Use https if node-exporter serves TLS")
    p.add_argument("--once", action="store_true",
                   help="Run one cycle and exit (exit code 2 if problems found)")
    p.add_argument("--json", action="store_true", help="With --once, print findings as JSON")
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def build_config(args):
    return Config(
        namespace=args.namespace,
        otel_selectors=args.otel_selector
        or ["app=splunk-otel-collector", "app.kubernetes.io/name=splunk-otel-collector"],
        node_exporter_selectors=args.node_exporter_selector
        or ["app.kubernetes.io/name=prometheus-node-exporter", "app=prometheus-node-exporter"],
        exclude_nodes=args.exclude_nodes,
        otel_require_node_coverage=not args.no_otel_node_coverage,
        restart_threshold=args.restart_threshold,
        skip_probes=args.skip_probes,
        probe_timeout=args.probe_timeout,
        otel_health_port=args.otel_health_port,
        otel_metrics_port=args.otel_metrics_port,
        node_exporter_port=args.node_exporter_port,
        node_exporter_scheme=args.node_exporter_scheme,
    )


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    cfg = build_config(args)
    cluster = args.cluster_name or args.context or "kubernetes"
    collector = KubeCollector(cfg, args.kubeconfig, args.context)
    notifier = Notifier(
        cluster,
        slack_url=os.getenv("SLACK_WEBHOOK_URL"),
        pagerduty_key=os.getenv("PAGERDUTY_ROUTING_KEY"),
    )

    if args.once:
        findings = run_cycle(collector, cfg, {})
        if args.json:
            print(json.dumps([f.__dict__ for f in findings], indent=2))
        else:
            for f in findings:
                print(f"[{f.severity}] {f.component}: {f.summary}")
            if not findings:
                print("OK: Splunk OTel Collector and node-exporter look healthy")
        return 2 if findings else 0

    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))

    tracker = AlertTracker(args.for_cycles, args.repeat_interval)
    state, api_failures = {}, 0
    LOG.info("Monitoring cluster '%s' every %ss", cluster, args.interval)

    while not stop["flag"]:
        started = time.time()
        try:
            findings = run_cycle(collector, cfg, state)
            api_failures = 0
        except Exception as exc:  # noqa: BLE001
            api_failures += 1
            LOG.error("Monitoring cycle failed (%d in a row): %s", api_failures, short(exc))
            findings = None
            if api_failures >= 3:
                findings = [Finding("monitor/kube-api", "critical", "monitor",
                                    f"Monitor cannot query the Kubernetes API: {short(exc)}")]
        if findings is not None:
            fire, repeat, resolve = tracker.update(findings)
            for f in fire:
                notifier.notify("fire", f)
            for f in repeat:
                notifier.notify("repeat", f)
            for f in resolve:
                notifier.notify("resolve", f)
            LOG.info("Cycle done: %d finding(s), %d active alert(s)",
                     len(findings), len(tracker.active))
        sleep_for = max(1, args.interval - (time.time() - started))
        for _ in range(int(sleep_for)):
            if stop["flag"]:
                break
            time.sleep(1)
    LOG.info("Stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
