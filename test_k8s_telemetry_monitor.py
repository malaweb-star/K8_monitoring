"""Offline tests for k8s_telemetry_monitor using simulated Kubernetes objects."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

import k8s_telemetry_monitor as m

NOW = datetime.now(timezone.utc)
CFG = m.Config(otel_selectors=["a=b"], node_exporter_selectors=["c=d"])


def pod(name, node, phase="Running", ready=True, waiting=None, last_term=None,
        restarts=0, owner="DaemonSet", ns="ns", uid=None):
    cs = NS(name="c", restart_count=restarts,
            state=NS(waiting=NS(reason=waiting) if waiting else None),
            last_state=NS(terminated=last_term))
    return NS(
        metadata=NS(name=name, namespace=ns, uid=uid or name,
                    owner_references=[NS(kind=owner)]),
        spec=NS(node_name=node),
        status=NS(phase=phase, reason=None, container_statuses=[cs],
                  conditions=[NS(type="Ready", status="True" if ready else "False")]),
    )


def node(name, ready=True):
    return NS(metadata=NS(name=name),
              status=NS(conditions=[NS(type="Ready", status="True" if ready else "False")]))


def test_parse_metrics():
    s = m.parse_prometheus_text('# HELP x\nfoo{a="1",b="2"} 3\nbar 4.5\nbad line\n')
    assert ("foo", {"a": "1", "b": "2"}, 3.0) in s and ("bar", {}, 4.5) in s


def test_daemonset_partially_down():
    ds = NS(metadata=NS(namespace="ns", name="agent"),
            status=NS(desired_number_scheduled=3, number_ready=2))
    f = m.check_workloads("splunk-otel", [ds], [], [])
    assert len(f) == 1 and "2/3" in f[0].summary and f[0].severity == "critical"


def test_nothing_found_is_critical():
    f = m.check_workloads("node-exporter", [], [], [])
    assert f and f[0].key == "node-exporter/not-found"


def test_pod_failures_and_restart_delta():
    st = {}
    p1 = pod("p1", "n1", waiting="CrashLoopBackOff", restarts=1)
    f = m.check_pods("splunk-otel", [p1], st, CFG, NOW)
    assert any("CrashLoopBackOff" in x.summary for x in f)
    p1b = pod("p1", "n1", restarts=3)
    f = m.check_pods("splunk-otel", [p1b], st, CFG, NOW)
    assert any("restarted 2 time" in x.summary for x in f)


def test_oom_recent_only():
    term = NS(reason="OOMKilled", finished_at=NOW - timedelta(seconds=60))
    old = NS(reason="OOMKilled", finished_at=NOW - timedelta(hours=5))
    assert any("OOMKilled" in x.summary for x in
               m.check_pods("x", [pod("a", "n1", last_term=term)], {}, CFG, NOW))
    assert not any("OOMKilled" in x.summary for x in
                   m.check_pods("x", [pod("a", "n1", last_term=old)], {}, CFG, NOW))


def test_pending_pod_and_not_ready():
    assert m.check_pods("x", [pod("a", "n1", phase="Pending", ready=False)], {}, CFG, NOW)
    assert m.check_pods("x", [pod("a", "n1", ready=False)], {}, CFG, NOW)


def test_node_coverage_and_exclusion():
    nodes = [node("n1"), node("n2"), node("cp1"), node("down", ready=False)]
    pods = [pod("a", "n1")]
    f = m.check_node_coverage("node-exporter", nodes, pods, CFG)
    assert {x.key for x in f} == {"node-exporter/node/n2/missing", "node-exporter/node/cp1/missing"}
    cfg = m.Config(exclude_nodes="^cp")
    f = m.check_node_coverage("node-exporter", nodes, pods, cfg)
    assert {x.key for x in f} == {"node-exporter/node/n2/missing"}
    assert m.check_node_ready(nodes, CFG)[0].key == "cluster/node/down/not-ready"


def test_otel_metrics_delta_and_queue():
    st = {}
    t1 = ("otelcol_exporter_send_failed_metric_points_total 5\n"
          "otelcol_exporter_queue_size 10\notelcol_exporter_queue_capacity 100\n")
    assert m.evaluate_otel_metrics(t1, "ns/p", st, CFG) == []  # baseline
    t2 = ("otelcol_exporter_send_failed_metric_points_total 9\n"
          "otelcol_exporter_queue_size 90\notelcol_exporter_queue_capacity 100\n")
    keys = {x.key for x in m.evaluate_otel_metrics(t2, "ns/p", st, CFG)}
    assert keys == {"splunk-otel/pod/ns/p/send_failed", "splunk-otel/pod/ns/p/queue"}


def test_node_exporter_content():
    good = "node_exporter_build_info 1\nnode_cpu_seconds_total 1\n"
    assert m.evaluate_node_exporter_text(good, "p") == []
    bad = good + 'node_scrape_collector_success{collector="hwmon"} 0\n'
    assert "hwmon" in m.evaluate_node_exporter_text(bad, "p")[0].summary
    assert m.evaluate_node_exporter_text("garbage 1\n", "p")


def test_tracker_for_cycles_resolve_repeat():
    t = m.AlertTracker(for_cycles=2, repeat_interval=100)
    f = m.Finding("k", "critical", "c", "s")
    assert t.update([f], now=0) == ([], [], [])          # first sighting, not yet
    fire, rep, res = t.update([f], now=10)
    assert fire == [f] and not rep and not res            # persists -> fire
    assert t.update([f], now=50) == ([], [], [])          # no repeat yet
    assert t.update([f], now=120)[1] == [f]               # reminder
    assert t.update([], now=130)[2] == [f]                # resolved
    assert t.update([f], now=140) == ([], [], [])         # flap restarts the count


class FakeCollector:
    def __init__(self, healthy):
        self.healthy = healthy
        self.otel = [pod("otel-1", "n1"), pod("otel-2", "n2")]
        self.ne = [pod("ne-1", "n1")] + ([pod("ne-2", "n2")] if healthy else [])

    def nodes(self):
        return [node("n1"), node("n2")]

    def pods(self, selectors):
        return self.otel if selectors == CFG.otel_selectors else self.ne

    def daemonsets(self, selectors):
        n = 2 if (self.healthy or selectors == CFG.otel_selectors) else 2
        ready = 2 if self.healthy or selectors == CFG.otel_selectors else 1
        return [NS(metadata=NS(namespace="ns", name="ds"),
                   status=NS(desired_number_scheduled=n, number_ready=ready))]

    def deployments(self, selectors):
        return []

    def proxy_get(self, pod, port, path, scheme=""):
        if port == CFG.otel_health_port:
            return '{"status":"Server available"}'
        if port == CFG.otel_metrics_port:
            return "otelcol_exporter_queue_size 1\notelcol_exporter_queue_capacity 100\n"
        return "node_exporter_build_info 1\nnode_cpu_seconds_total 1\n"


def test_full_cycle_healthy_and_node_exporter_down():
    assert m.run_cycle(FakeCollector(True), CFG, {}) == []
    f = m.run_cycle(FakeCollector(False), CFG, {})
    keys = {x.key for x in f}
    assert "node-exporter/node/n2/missing" in keys
    assert any(k.startswith("node-exporter/ds/") for k in keys)


if __name__ == "__main__":
    import sys
    import pytest
    sys.exit(pytest.main([__file__, "-q"]))
