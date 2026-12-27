"""Runs the shop as Kubernetes Deployments, using the cluster's REST API directly.

SENTINEL itself runs as a pod. Every change is one server-side apply of the full
Deployment, so the cluster does the rolling update and old pods serve until new
ones are ready.
"""
import asyncio
import json
import logging
import os
import ssl
import time
from pathlib import Path

from aiohttp import ClientError, ClientSession, ClientTimeout

from .runtime import HEADERS, Replica, Runtime
from .topology import DEPS

ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
ROLLOUT_SECONDS = 90
log = logging.getLogger("sentinel")


class KubernetesRuntime(Runtime):
    def __init__(self, api=None, namespace=None, port=8080):
        super().__init__()
        self.in_cluster = api is None
        self.api = api or "https://{KUBERNETES_SERVICE_HOST}:{KUBERNETES_SERVICE_PORT}".format(**os.environ)
        self.namespace = namespace or (ACCOUNT / "namespace").read_text().strip()
        self.image = os.environ.get("SENTINEL_IMAGE", "sentinel:local")
        self.port = port
        self.counts = {s: 1 for s in DEPS}
        self.generation = {s: 0 for s in DEPS}  # changing it forces new pods
        self.seen = set()

    async def start(self):
        self.http = ClientSession(timeout=ClientTimeout(total=1), headers=HEADERS)
        self.tls = ssl.create_default_context(cafile=ACCOUNT / "ca.crt") if self.in_cluster else None
        self.cluster = ClientSession(timeout=ClientTimeout(total=5))
        await asyncio.gather(*map(self._roll, DEPS))
        self.touched.clear()

    async def stop(self):
        """The shop keeps running; only the control plane is going away."""
        await self.http.close()
        await self.cluster.close()

    async def _call(self, method, path, **kwargs):
        headers = kwargs.pop("headers", {})
        if self.in_cluster:  # read each time because the token is rotated
            headers["Authorization"] = "Bearer " + (ACCOUNT / "token").read_text()
        async with self.cluster.request(method, self.api + path, headers=headers,
                                        ssl=self.tls or True, **kwargs) as r:
            if r.status >= 400:
                raise RuntimeError(f"Kubernetes API {r.status}: {(await r.text())[:300]}")
            return await r.json()

    def _deployment_path(self, service):
        return f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{service}"

    def _manifest(self, service):
        version, behaviour, _ = self.releases[service][-1]
        labels = {"app": service, "part-of": "sentinel-shop"}
        env = {"SERVICE_NAME": service, "PORT": str(self.port),
               "VERSION": version, "BEHAVIOUR": behaviour}
        return {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": service, "labels": labels},
            "spec": {
                "replicas": self.counts[service],
                "selector": {"matchLabels": labels},
                "strategy": {"type": "RollingUpdate",
                             "rollingUpdate": {"maxSurge": "100%", "maxUnavailable": 0}},
                "template": {
                    "metadata": {"labels": {**labels, "version": version},
                                 "annotations": {"sentinel/generation": str(self.generation[service])}},
                    "spec": {
                        "terminationGracePeriodSeconds": 5,
                        "automountServiceAccountToken": False,
                        "securityContext": {"runAsNonRoot": True, "runAsUser": 10001},
                        "containers": [{
                            "name": "service", "image": self.image, "imagePullPolicy": "IfNotPresent",
                            "command": ["python", "-m", "sentinel.service"],
                            "env": [{"name": k, "value": v} for k, v in env.items()],
                            "ports": [{"containerPort": self.port}],
                            "readinessProbe": {"httpGet": {"path": "/metrics", "port": self.port},
                                               "periodSeconds": 1, "timeoutSeconds": 1},
                            # keep serving while callers learn that this pod is leaving
                            "lifecycle": {"preStop": {"exec": {"command": ["sleep", "2"]}}},
                            "securityContext": {"allowPrivilegeEscalation": False,
                                                "capabilities": {"drop": ["ALL"]}},
                            "resources": {"requests": {"cpu": "25m", "memory": "48Mi"},
                                          "limits": {"memory": "160Mi"}}}]}}}}

    async def _roll(self, service):
        """Apply the wanted state and wait until exactly those pods are serving."""
        self.touched.add(service)
        async with self.locks[service]:
            path, want = self._deployment_path(service), self.counts[service]
            applied = await self._call("PATCH", path, params={"fieldManager": "sentinel", "force": "true"},
                                       data=json.dumps(self._manifest(service)),
                                       headers={"Content-Type": "application/apply-patch+yaml"})
            deadline = time.time() + ROLLOUT_SECONDS
            while time.time() < deadline:
                status = (await self._call("GET", path)).get("status", {})
                if (status.get("observedGeneration", 0) >= applied["metadata"]["generation"]
                        and all(status.get(k, 0) == want for k in
                                ("replicas", "updatedReplicas", "availableReplicas"))):
                    await self._refresh()
                    return
                await asyncio.sleep(0.3)
        raise RuntimeError(f"{service} rollout did not finish")

    async def _refresh(self):
        """Learn which pods exist. A pod that was ready once still counts after it fails."""
        pods = await self._call("GET", f"/api/v1/namespaces/{self.namespace}/pods",
                                params={"labelSelector": "part-of=sentinel-shop"})
        found, alive = {s: [] for s in DEPS}, set()
        for pod in pods["items"]:
            meta, status = pod["metadata"], pod.get("status", {})
            if meta.get("deletionTimestamp") or not status.get("podIP"):
                continue
            ready = any(c["type"] == "Ready" and c["status"] == "True"
                        for c in status.get("conditions", []))
            if ready or meta["uid"] in self.seen:
                alive.add(meta["uid"])
                found[meta["labels"]["app"]].append(
                    Replica(f"{status['podIP']}:{self.port}", meta["labels"]["version"]))
        self.seen = alive
        changed = found != self.replicas
        self.replicas = found
        if changed:
            await self._publish()

    async def scrape(self):
        try:
            await self._refresh()
        except (ClientError, OSError, asyncio.TimeoutError, RuntimeError) as e:
            log.warning("using the last known pods: %s", e)
        return await super().scrape()

    async def restart(self, service):
        self.generation[service] += 1
        await self._roll(service)

    async def deploy(self, service, version, behaviour="good"):
        self.releases[service].append((version, behaviour, time.time()))
        await self._roll(service)

    async def rollback(self, service):
        if len(self.releases[service]) < 2:
            raise RuntimeError("no earlier release")
        self.releases[service].pop()
        await self._roll(service)

    async def scale(self, service, count):
        self.counts[service] = max(count, self.counts[service])
        await self._roll(service)

    async def reset(self):
        dirty = list(self.touched)
        for s in dirty:
            self.releases[s] = [("v1", "good", 0.0)]
            self.counts[s] = 1
            self.generation[s] += 1
        await asyncio.gather(*map(self._roll, dirty))
        self.touched.clear()
