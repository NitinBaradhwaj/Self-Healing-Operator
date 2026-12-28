"""Everything that talks to the Kubernetes API: reading facts and patching Deployments."""
import time
from typing import Any, Mapping

from kubernetes import client, config
from kubernetes.client.rest import ApiException

from selfheal.quantity import to_bytes

ANNOT_ID = "selfheal.dev/remediation-id"
ANNOT_OPT_OUT = "selfheal.dev/opt-out"
ARGO_TRACKING = "argocd.argoproj.io/tracking-id"
FIELD_MANAGER = "selfheal-operator"


def load_config() -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()


def _selector(dep: Any) -> str:
    return ",".join(f"{k}={v}" for k, v in (dep.spec.selector.match_labels or {}).items())


class Kube:
    def __init__(self) -> None:
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()
        self.hpa = client.AutoscalingV2Api()
        self.custom = client.CustomObjectsApi()
        self._nodes: tuple[float, int | None] = (0.0, None)

    # ---- reading ---------------------------------------------------------
    def owning_deployment(self, pod: Mapping[str, Any]) -> str | None:
        """Pod -> ReplicaSet -> Deployment. Fixes are made on the Deployment, since pods come and go."""
        meta = pod.get("metadata") or {}
        for ref in meta.get("ownerReferences") or []:
            if ref.get("kind") != "ReplicaSet":
                continue
            try:
                rs = self.apps.read_namespaced_replica_set(ref["name"], meta["namespace"])
            except ApiException as e:
                if e.status == 404:
                    return None
                raise
            for owner in rs.metadata.owner_references or []:
                if owner.kind == "Deployment":
                    return str(owner.name)
        return None

    def deployment(self, ns: str, name: str) -> Any:
        return self.apps.read_namespaced_deployment(name, ns)

    @staticmethod
    def container_memory_raw(dep: Any, container: str) -> tuple[str | None, str | None]:
        """(limit, request) exactly as written, e.g. ("128Mi", "128Mi")."""
        for c in dep.spec.template.spec.containers:
            if c.name == container:
                res = c.resources
                lim = (res.limits or {}).get("memory") if res else None
                req = (res.requests or {}).get("memory") if res else None
                return lim, req
        return None, None

    @staticmethod
    def gitops_managed(dep: Any) -> bool:
        return ARGO_TRACKING in (dep.metadata.annotations or {})

    @staticmethod
    def opted_out(dep: Any) -> bool:
        return (dep.metadata.annotations or {}).get(ANNOT_OPT_OUT) == "true"

    def hpa_scales_on_memory(self, ns: str, name: str) -> bool:
        for h in self.hpa.list_namespaced_horizontal_pod_autoscaler(ns).items:
            ref = h.spec.scale_target_ref
            if ref.kind == "Deployment" and ref.name == name:
                for m in h.spec.metrics or []:
                    if m.type == "Resource" and m.resource and m.resource.name == "memory":
                        return True
        return False

    def vpa_active(self, ns: str, name: str) -> bool:
        try:
            vpas = self.custom.list_namespaced_custom_object(
                "autoscaling.k8s.io", "v1", ns, "verticalpodautoscalers")
        except ApiException as e:
            if e.status == 404:  # VPA not installed in this cluster
                return False
            raise
        for v in vpas.get("items", []):
            spec = v.get("spec", {})
            ref = spec.get("targetRef", {})
            mode = (spec.get("updatePolicy") or {}).get("updateMode", "Auto")
            if ref.get("kind") == "Deployment" and ref.get("name") == name and mode not in ("Off", "Initial"):
                return True
        return False

    def recent_image_change(self, dep: Any, container: str, window_s: int = 1800) -> bool:
        """Did the newest rollout change this container's image in the last 30 min?"""
        name = dep.metadata.name
        rss = [rs for rs in self.apps.list_namespaced_replica_set(
                   dep.metadata.namespace, label_selector=_selector(dep)).items
               if any(o.kind == "Deployment" and o.name == name for o in rs.metadata.owner_references or [])]
        if len(rss) < 2:
            return False
        rss.sort(key=lambda rs: int((rs.metadata.annotations or {}).get("deployment.kubernetes.io/revision", "0")))

        def image(rs: Any) -> str | None:
            return next((c.image for c in rs.spec.template.spec.containers if c.name == container), None)

        newest, previous = rss[-1], rss[-2]
        age = time.time() - newest.metadata.creation_timestamp.timestamp()
        return age < window_s and image(newest) != image(previous)

    def smallest_node_memory(self) -> int | None:
        ts, value = self._nodes
        if value is None or time.time() - ts > 300:
            mems = [to_bytes(n.status.allocatable["memory"]) for n in self.core.list_node().items
                    if n.status and n.status.allocatable and "memory" in n.status.allocatable]
            value = min(mems) if mems else None
            self._nodes = (time.time(), value)
        return value

    def limitrange_max(self, ns: str) -> int | None:
        caps = [to_bytes(item.max["memory"])
                for lr in self.core.list_namespaced_limit_range(ns).items
                for item in lr.spec.limits or []
                if item.type == "Container" and item.max and item.max.get("memory")]
        return min(caps) if caps else None

    def quota_headroom(self, ns: str) -> int | None:
        rooms = []
        for q in self.core.list_namespaced_resource_quota(ns).items:
            hard = (q.status.hard or {}) if q.status else {}
            used = (q.status.used or {}) if q.status else {}
            if "limits.memory" in hard:
                rooms.append(to_bytes(hard["limits.memory"]) - to_bytes(used.get("limits.memory", "0")))
        return min(rooms) if rooms else None

    def deployment_count(self, ns: str) -> int:
        return len(self.apps.list_namespaced_deployment(ns).items)

    # ---- writing ---------------------------------------------------------
    def patch_memory(self, ns: str, name: str, container: str, limit: str, request: str | None,
                     remediation_id: str, dry_run: bool = False) -> None:
        """Set absolute values (never "+25%"), so repeating the call is harmless."""
        resources: dict[str, Any] = {"limits": {"memory": limit}}
        if request is not None:
            resources["requests"] = {"memory": request}
        body = {
            "metadata": {"annotations": {ANNOT_ID: remediation_id}},
            "spec": {"template": {"spec": {"containers": [{"name": container, "resources": resources}]}}},
        }
        kwargs: dict[str, Any] = {"field_manager": FIELD_MANAGER}
        if dry_run:
            kwargs["dry_run"] = "All"
        self.apps.patch_namespaced_deployment(name, ns, body, **kwargs)

    # ---- verifying -------------------------------------------------------
    def fix_outcome(self, ns: str, name: str, container: str, target_limit: str) -> tuple[str, str]:
        """Return ("healthy" | "unhealthy" | "superseded", explanation)."""
        dep = self.deployment(ns, name)
        lim, _ = self.container_memory_raw(dep, container)
        if lim is None or to_bytes(lim) != to_bytes(target_limit):
            return "superseded", f"the limit is now {lim}, not {target_limit}: someone else changed it"

        pods = [p for p in self.core.list_namespaced_pod(ns, label_selector=_selector(dep)).items
                if not p.metadata.deletion_timestamp]
        fixed = []
        for p in pods:
            for c in p.spec.containers:
                plim = ((c.resources.limits or {}).get("memory") if c.resources else None)
                if c.name == container and plim and to_bytes(plim) == to_bytes(target_limit):
                    fixed.append(p)
        if not fixed:
            return "unhealthy", "no pods are running with the new limit yet"
        for p in fixed:
            for cs in p.status.container_statuses or []:
                if cs.name != container:
                    continue
                term = cs.last_state.terminated if cs.last_state else None
                if term and term.reason == "OOMKilled":
                    return "unhealthy", f"{p.metadata.name} was OOMKilled again at {target_limit}"
                if not cs.ready:
                    return "unhealthy", f"{p.metadata.name} is not ready"
        return "healthy", f"{len(fixed)} pod(s) healthy at {target_limit}"
