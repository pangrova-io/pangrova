"""Offline render checks; never install resources or claim live readiness."""
import copy
import json
import os
from pathlib import Path
import subprocess
import unittest

import yaml

CHART = Path(__file__).resolve().parents[1]
HELM = os.environ.get("HELM_BINARY", "helm")
ROOT_SCOPE_HEX = "73797374656d2f726f6f742d6469726563746f72792f7631"

def values(count=3, mode="serve", profile="root"):
    voters = []
    for i in range(count):
        v = {"name": f"voter-{i}", "secretName": f"voter-{i}-issued", "profile": profile, "mode": mode}
        if profile == "root":
            # Reserved example domains and deterministic non-secret leaf pins.
            v.update(probeTlsServerName=f"meta-{i}.example.invalid",
                     probeServerLeafSha256Hex=f"{i + 1:064x}")
        if profile == "root" and mode in ("fresh-root", "resume-root"):
            v.update(bootstrapManifestSecret="signed-original-root", bootstrapGenesisSecret="signed-original-genesis")
        if profile == "remote" and mode in ("fresh-target", "resume-target"):
            v.update(bootstrapTargetSecret="signed-original-target")
        voters.append(v)
    root = {
        "candidateOnly": True,
        "image": "registry.invalid/pangrova-meta@sha256:" + "a" * 64,
        "allowSingleVoter": count == 1,
        "voters": voters,
        "provider": {"cidrs": ["192.0.2.7/32"], "port": 443},
        "providerCallback": {"namespace": "candidate-provider", "podLabels": {"pangrova.io/root-provider": "true"}},
        "operatorSignerSha256Hex": "b"*64 if profile == "root" and mode in ("fresh-root","resume-root") else "",
        "probeReady": {"timeoutMs": 2000},
        "clients": [],
    }
    if profile == "root":
        root["probeReady"]["root"] = {
            "clusterHex": "636c7573746572",
            "groupHex": "726f6f74",
            "scopeIdHex": ROOT_SCOPE_HEX,
            "ownerEpoch": 1,
            "directoryRevision": 1,
            "authorityEpoch": 1,
            "caPem": "/pangrova-meta-input/user-ca.pem",
            "clientCertificatePem": "/pangrova-meta-input/probe-cert.pem",
            "clientPrivateKeyPem": "/pangrova-meta-input/probe-key.pem",
        }
    else:
        root["provider"] = {"cidrs": [], "port": 443}
        root["providerCallback"] = {"namespace": "", "podLabels": {}}
        root["rootPeers"] = {"cidrs": ["192.0.2.10/32"], "port": 9402}
    return root

def render(v):
    # JSON is valid YAML, no secrets are present in the chart input.
    return subprocess.run([HELM, "template", "pangrova-meta-test", str(CHART), "--namespace",
                           "candidate-system", "--kube-version", "1.32.0", "--values", "-"],
                          input=json.dumps(v), text=True, capture_output=True, timeout=30)

class Render(unittest.TestCase):
    def test_default_refuses_activation(self):
        self.assertNotEqual(render({}).returncode, 0)

    def test_exact_voter_topology_and_real_readiness_probes(self):
        for count in (1, 3, 5):
            with self.subTest(count=count):
                r = render(values(count))
                self.assertEqual(r.returncode, 0, r.stderr)
                docs = [d for d in yaml.safe_load_all(r.stdout) if d]
                sts = [d for d in docs if d["kind"] == "StatefulSet"]
                services = [d for d in docs if d["kind"] == "Service"]
                pdb = next(d for d in docs if d["kind"] == "PodDisruptionBudget")
                policy = next(d for d in docs if d["kind"] == "NetworkPolicy")
                self.assertEqual(len(sts), count)
                self.assertEqual(len(services), count)
                self.assertEqual(pdb["spec"]["minAvailable"], count // 2 + 1)
                distinct = []
                for node in sts:
                    spec = node["spec"]
                    pod = spec["template"]["spec"]
                    self.assertEqual(spec["replicas"], 1)
                    self.assertEqual(spec["updateStrategy"]["type"], "OnDelete")
                    self.assertEqual(spec["persistentVolumeClaimRetentionPolicy"], {"whenDeleted":"Retain","whenScaled":"Retain"})
                    self.assertFalse(pod["automountServiceAccountToken"])
                    self.assertEqual(pod["securityContext"]["runAsUser"], 10001)
                    self.assertEqual("affinity" in pod, count > 1)
                    self.assertEqual(spec["volumeClaimTemplates"][0]["spec"]["accessModes"], ["ReadWriteOnce"])
                    inputs = next(v for v in pod["volumes"] if v["name"] == "issued-input")
                    self.assertEqual(inputs["projected"]["defaultMode"], 288)
                    distinct.append(inputs["projected"]["sources"][0]["secret"]["name"])
                    self.assertEqual(len(inputs["projected"]["sources"]), 1)
                    self.assertEqual([item["key"] for item in inputs["projected"]["sources"][0]["secret"]["items"]], [
                        "config.json", "root-group.hex", "process-incarnation.hex",
                        "peer-ca.pem", "peer-cert.pem", "peer-key.pem",
                        "user-ca.pem", "user-cert.pem", "user-key.pem",
                        "provider-ca.pem", "provider-admin-cert.pem", "provider-admin-key.pem",
                        "probe-cert.pem", "probe-key.pem",
                    ])
                    self.assertEqual(next(v for v in pod["volumes"] if v["name"] == "private-input")["emptyDir"]["medium"], "Memory")
                    container = pod["containers"][0]
                    self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
                    self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
                    self.assertIn("exec /usr/local/bin/meta-server serve ", container["args"][0])
                    self.assertNotIn("fresh-root", container["args"][0])
                    self.assertEqual([m["mountPath"] for m in container["volumeMounts"]], ["/pangrova-meta-input","/pangrova-meta-data"])
                    self.assertTrue(container["volumeMounts"][0]["readOnly"])
                    self.assertNotIn("issued-input", [m["name"] for m in container["volumeMounts"]])
                    for port in container["ports"]:
                        self.assertNotIn("hostPort", port)
                    self.assertEqual(container["livenessProbe"]["tcpSocket"], {"port": "peer"})
                    self.assertEqual(container["startupProbe"]["tcpSocket"], {"port": "peer"})
                    self.assertGreaterEqual(container["livenessProbe"]["failureThreshold"], 3)
                    readiness = container["readinessProbe"]["exec"]["command"]
                    self.assertEqual(readiness[:2], ["/bin/sh", "-ec"])
                    self.assertIn("exec /usr/local/bin/meta-server probe-ready", readiness[2])
                    self.assertIn("https://127.0.0.1:9403", readiness[2])
                    self.assertIn("meta-", readiness[2])
                    self.assertIn("/pangrova-meta-input/user-ca.pem", readiness[2])
                    self.assertIn("/pangrova-meta-input/probe-cert.pem", readiness[2])
                    self.assertIn("/pangrova-meta-input/probe-key.pem", readiness[2])
                    self.assertGreater(container["readinessProbe"]["timeoutSeconds"], 2)
                    self.assertIn("636c7573746572", readiness[2])
                    self.assertIn("726f6f74", readiness[2])
                    self.assertIn(ROOT_SCOPE_HEX, readiness[2])
                    # Verify stable name pairing and peer-only unready endpoints.
                    svc = next(s for s in services if s["metadata"]["name"] == spec["serviceName"])
                    self.assertTrue(svc["spec"]["publishNotReadyAddresses"])
                    self.assertEqual(svc["spec"]["clusterIP"], "None")
                    self.assertEqual(svc["spec"]["ports"], [{"name":"peer","port":9402,"targetPort":"peer"}])
                self.assertEqual(len(set(distinct)), count)
                self.assertEqual(policy["spec"]["policyTypes"], ["Ingress","Egress"])
                self.assertEqual(policy["spec"]["ingress"][1]["ports"][0]["port"], 9403)
                self.assertEqual(policy["spec"]["ingress"][1]["from"], [{
                    "namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"candidate-provider"}},
                    "podSelector":{"matchLabels":{"pangrova.io/root-provider":"true"}}}])
                self.assertNotIn("candidate-clients", r.stdout)
                self.assertEqual(policy["spec"]["egress"][-1]["to"], [{"ipBlock":{"cidr":"192.0.2.7/32"}}])
                lowered = r.stdout.lower()
                for forbidden in ("postgres", "zookeeper", "etcd", "recovery-daemon", "recovery_daemon"):
                    self.assertNotIn(forbidden, lowered)

    def test_explicit_client_selectors_are_narrow_and_never_wildcard(self):
        v = values(3)
        v["clients"] = [{"namespace": "pangrova-system", "podLabels": {"app": "pangrova-coordinator", "component": "coordinator"}}]
        r = render(v)
        self.assertEqual(r.returncode, 0, r.stderr)
        policy = next(d for d in yaml.safe_load_all(r.stdout) if d and d["kind"] == "NetworkPolicy")
        self.assertEqual(policy["spec"]["ingress"][2], {
            "from": [{
                "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "pangrova-system"}},
                "podSelector": {"matchLabels": {"app": "pangrova-coordinator", "component": "coordinator"}},
            }],
            "ports": [{"protocol": "TCP", "port": 9403}],
        })
        for bad in (
            [{"namespace": "pangrova-system", "podLabels": {}}],
            [{"namespace": "", "podLabels": {"app": "x"}}],
            [{"namespace": "Bad_Namespace", "podLabels": {"app": "x"}}],
            [{"namespace": "pangrova-system", "podLabels": {"app": "x"}, "cidr": "0.0.0.0/0"}],
        ):
            bad_values = values(3)
            bad_values["clients"] = bad
            with self.subTest(bad=bad):
                self.assertNotEqual(render(bad_values).returncode, 0)

    def test_explicit_fresh_resume_recovery_and_no_automatic_fallback(self):
        for mode in ("fresh-root","resume-root","root-recover"):
            with self.subTest(mode=mode):
                r = render(values(3, mode))
                self.assertEqual(r.returncode,0,r.stderr)
                sts = [d for d in yaml.safe_load_all(r.stdout) if d and d["kind"] == "StatefulSet"]
                for node in sts:
                    pod=node["spec"]["template"]["spec"]
                    cmd=pod["containers"][0]["args"][0]
                    self.assertIn(f"exec /usr/local/bin/meta-server {mode} ",cmd)
                    self.assertEqual(cmd.count("exec /usr/local/bin/meta-server"),1)
                    bootstrap=mode in ("fresh-root","resume-root")
                    self.assertEqual("signed-manifest" in cmd,bootstrap)
                    if bootstrap:
                        self.assertIn('pin="' + "b"*64 + '"',cmd)
                        self.assertNotIn("operator-key-sha256.hex",r.stdout)
                    self.assertEqual(len(next(v for v in pod["volumes"] if v["name"]=="issued-input")["projected"]["sources"]),3 if bootstrap else 1)
                    self.assertIn("exec /usr/local/bin/meta-server probe-ready", pod["containers"][0]["readinessProbe"]["exec"]["command"][2])

    def test_remote_profile_target_modes_input_layout_and_network_policy(self):
        for mode in ("serve", "fresh-target", "resume-target"):
            with self.subTest(mode=mode):
                r = render(values(3, mode, profile="remote"))
                self.assertEqual(r.returncode, 0, r.stderr)
                docs = [d for d in yaml.safe_load_all(r.stdout) if d]
                sts = [d for d in docs if d["kind"] == "StatefulSet"]
                services = [d for d in docs if d["kind"] == "Service"]
                pdb = next(d for d in docs if d["kind"] == "PodDisruptionBudget")
                policy = next(d for d in docs if d["kind"] == "NetworkPolicy")
                self.assertEqual(len(sts), 3)
                self.assertEqual(len(services), 3)
                self.assertEqual(pdb["spec"]["minAvailable"], 2)
                target = mode in ("fresh-target", "resume-target")
                for node in sts:
                    pod = node["spec"]["template"]["spec"]
                    self.assertTrue(pod["securityContext"]["runAsNonRoot"])
                    self.assertEqual(pod["securityContext"]["runAsUser"], 10001)
                    self.assertEqual(pod["securityContext"]["runAsGroup"], 10001)
                    self.assertEqual(pod["securityContext"]["fsGroup"], 10001)
                    self.assertEqual(node["spec"]["template"]["metadata"]["labels"]["pangrova.io/profile"], "remote")
                    init_args = pod["initContainers"][0]["args"][0]
                    self.assertIn("group-id.hex", init_args)
                    self.assertNotIn("root-group.hex", init_args)
                    for name in ("user-ca.pem", "user-cert.pem", "user-key.pem", "provider-ca.pem", "provider-admin-cert.pem", "provider-admin-key.pem"):
                        self.assertNotIn(name, init_args)
                    if target:
                        self.assertIn("signed-target-bootstrap", init_args)
                        self.assertIn("root-created-term", init_args)
                        self.assertIn("548864", init_args)
                    else:
                        self.assertNotIn("signed-target-bootstrap", init_args)
                        self.assertNotIn("root-created-term", init_args)
                    inputs = next(v for v in pod["volumes"] if v["name"] == "issued-input")
                    sources = inputs["projected"]["sources"]
                    self.assertEqual(len(sources), 2 if target else 1)
                    first = sources[0]["secret"]
                    self.assertEqual(first["name"], node["spec"]["template"]["metadata"]["labels"]["pangrova.io/voter"] + "-issued")
                    self.assertEqual([item["key"] for item in first["items"]], [
                        "config.json", "group-id.hex", "process-incarnation.hex",
                        "peer-ca.pem", "peer-cert.pem", "peer-key.pem"
                    ])
                    if target:
                        self.assertEqual(sources[1]["secret"]["name"], "signed-original-target")
                        self.assertEqual([item["key"] for item in sources[1]["secret"]["items"]], [
                            "signed-target-bootstrap", "root-created-term",
                            "root-created-node", "root-created-index"
                        ])
                    container = pod["containers"][0]
                    self.assertEqual(container["ports"], [{"name": "peer", "containerPort": 9402}])
                    self.assertNotIn("user", [p["name"] for p in container["ports"]])
                    cmd = container["args"][0]
                    self.assertIn(f"exec /usr/local/bin/meta-server {mode} /pangrova-meta-input/config.json \"$group\" \"$process\"", cmd)
                    self.assertNotIn("user", cmd)
                    self.assertNotIn("operator-key-sha256", cmd)
                    if target:
                        self.assertIn("/pangrova-meta-input/signed-target-bootstrap \"$term\" \"$node\" \"$index\"", cmd)
                        self.assertIn("case \"$index\" in *[1-9]*)", cmd)
                    else:
                        self.assertNotIn("signed-target-bootstrap", cmd)
                        self.assertNotIn("root-created-", cmd)
                    self.assertEqual(container["securityContext"]["readOnlyRootFilesystem"], True)
                    self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
                    self.assertEqual(container["livenessProbe"]["tcpSocket"], {"port": "peer"})
                    self.assertEqual(container["startupProbe"]["tcpSocket"], {"port": "peer"})
                    readiness = container["readinessProbe"]["exec"]["command"]
                    self.assertEqual(readiness[:2], ["/bin/sh", "-ec"])
                    self.assertIn("exec /usr/local/bin/meta-server probe-remote-ready", readiness[2])
                    self.assertIn("/pangrova-meta-input/config.json", readiness[2])
                    self.assertIn("/pangrova-meta-input/group-id.hex", readiness[2])
                    self.assertIn("/pangrova-meta-input/process-incarnation.hex", readiness[2])
                    self.assertGreater(container["readinessProbe"]["timeoutSeconds"], 2)
                self.assertEqual(policy["spec"]["podSelector"]["matchLabels"]["pangrova.io/profile"], "remote")
                self.assertEqual(policy["spec"]["ingress"], [
                    {"from": [{"podSelector": {"matchLabels": {
                        "app.kubernetes.io/name": "pangrova-meta",
                        "app.kubernetes.io/instance": "pangrova-meta-test"}}}],
                     "ports": [{"protocol": "TCP", "port": 9402}]},
                    {"from": [{"ipBlock": {"cidr": "192.0.2.10/32"}}],
                     "ports": [{"protocol": "TCP", "port": 9402}]},
                ])
                self.assertNotIn("candidate-provider", r.stdout)
                self.assertNotIn("9403", r.stdout)
                lowered = r.stdout.lower()
                for forbidden in ("postgres", "zookeeper", "etcd", "recovery-daemon", "recovery_daemon"):
                    self.assertNotIn(forbidden, lowered)

    def test_remote_profile_rejects_invalid_profiles_modes_secrets_and_network(self):
        bad = []
        a = values(3, profile="remote"); a["voters"][1]["profile"] = "root"; bad.append(a)
        a = values(3, "fresh-target", profile="remote"); del a["voters"][0]["bootstrapTargetSecret"]; bad.append(a)
        a = values(3, "resume-target", profile="remote"); a["voters"][0]["bootstrapTargetSecret"] = a["voters"][0]["secretName"]; bad.append(a)
        a = values(3, "fresh-target", profile="remote"); a["voters"][0]["bootstrapManifestSecret"] = "unneeded"; bad.append(a)
        a = values(3, "serve", profile="remote"); a["voters"][0]["bootstrapTargetSecret"] = "unneeded"; bad.append(a)
        a = values(3, "fresh-root", profile="remote"); bad.append(a)
        a = values(3, "root-recover", profile="remote"); bad.append(a)
        a = values(3, "fresh-target"); bad.append(a)
        a = values(3, "serve"); a["voters"][0]["bootstrapTargetSecret"] = "unneeded"; bad.append(a)
        a = values(3, profile="remote"); del a["rootPeers"]; bad.append(a)
        a = values(3, profile="remote"); a["rootPeers"] = {"cidrs": ["0.0.0.0/0"], "port": 9402}; bad.append(a)
        a = values(3, profile="remote"); a["rootPeers"] = {"cidrs": ["192.0.2.10/32"], "port": 0}; bad.append(a)
        a = values(3, profile="remote"); a["provider"]["cidrs"] = ["192.0.2.7/32"]; bad.append(a)
        a = values(3, profile="remote"); a["voters"][0]["profile"] = "other"; bad.append(a)
        a = values(3); a["rootPeers"] = {"cidrs": ["192.0.2.10/32"], "port": 9402}; bad.append(a)
        a = values(3, profile="remote"); a["clients"] = [{"namespace": "p", "podLabels": {"app": "c"}}]; bad.append(a)
        a = values(3, profile="remote"); a["probeReady"]["root"] = values(3)["probeReady"]["root"]; bad.append(a)
        a = values(3, profile="remote"); a["voters"][0]["probeServerLeafSha256Hex"] = "c" * 64; bad.append(a)
        for v in bad:
            with self.subTest(v=v):
                r = render(v)
                self.assertNotEqual(r.returncode, 0, r.stdout)

    def test_missing_mtls_probe_and_bootstrap_inputs_rejected(self):
        bad = []
        # Missing real mTLS readiness inputs for root profile.
        a = values(3); del a["probeReady"]["root"]; bad.append(a)
        for key in ("caPem", "clientCertificatePem", "clientPrivateKeyPem", "clusterHex", "groupHex", "scopeIdHex",
                    "ownerEpoch", "directoryRevision", "authorityEpoch"):
            a = values(3); del a["probeReady"]["root"][key]; bad.append(a)
        a = values(3); a["probeReady"]["root"]["caPem"] = "/etc/pangrova-meta/user-ca.pem"; bad.append(a)
        a = values(3); a["probeReady"]["root"]["caPem"] = "/pangrova-meta-input/other-ca.pem"; bad.append(a)
        a = values(3); a["probeReady"]["root"]["clientCertificatePem"] = "/pangrova-meta-input/other-cert.pem"; bad.append(a)
        a = values(3); a["probeReady"]["root"]["clientPrivateKeyPem"] = "/pangrova-meta-input/other-key.pem"; bad.append(a)
        a = values(3); a["probeReady"]["root"]["scopeIdHex"] = "00"; bad.append(a)
        a = values(3); a["probeReady"]["root"]["clientCertificatePem"] = a["probeReady"]["root"]["clientPrivateKeyPem"]; bad.append(a)
        for field in ("probeTlsServerName", "probeServerLeafSha256Hex"):
            a = values(3); del a["voters"][0][field]; bad.append(a)
        a = values(3); a["voters"][0]["probeServerLeafSha256Hex"] = "A" * 64; bad.append(a)
        a = values(3); a["voters"][0]["probeTlsServerName"] = "bad name"; bad.append(a)
        a = values(3); del a["voters"][0]["secretName"]; bad.append(a)
        a = values(3); a["probeReady"]["timeoutMs"] = 0; bad.append(a)
        a = values(3); a["probeReady"]["timeoutMs"] = 10001; bad.append(a)
        for v in bad:
            with self.subTest(v=v):
                self.assertNotEqual(render(v).returncode, 0)

    def test_bad_inputs_and_legacy_services_rejected(self):
        bad = []
        for count in (0,2,4):
            bad.append(values(count))
        single=values(1);single["allowSingleVoter"]=False;bad.append(single)
        a=values();a["candidateOnly"]=False;bad.append(a)
        a=values();a["image"]="registry.invalid/pangrova-meta:latest";bad.append(a)
        a=values();a["voters"][1]["secretName"]=a["voters"][0]["secretName"];bad.append(a)
        a=values();a["voters"][1]["name"]=a["voters"][0]["name"];bad.append(a)
        a=values();a["voters"][0]["mode"]="auto";bad.append(a)
        a=values();a["voters"][0]["bootstrapManifestSecret"]="unneeded";bad.append(a)
        a=values(3,"fresh-root");del a["voters"][0]["bootstrapGenesisSecret"];bad.append(a)
        a=values(3,"resume-root");a["voters"][0]["bootstrapGenesisSecret"]=a["voters"][0]["secretName"];bad.append(a)
        for cidr in ("0.0.0.0/0","::/0","0.0.0.0/00","10.1.1.1/33","::1/129","10.0.0.0/8","::1/64","all"):
            a=values();a["provider"]["cidrs"]=[cidr];bad.append(a)
        a=values();a["provider"]["cidrs"]=[];bad.append(a)
        a=values();a["providerCallback"]["podLabels"]={};bad.append(a)
        a=values();a["client"]={"namespace":"public","podLabels":{"a":"b"}};bad.append(a)
        a=values(3,"fresh-root");a["operatorSignerSha256Hex"]="";bad.append(a)
        # Helm merges maps with defaults; empty DNS selector via null must fail.
        a=values();a["dns"]={"namespace":"","podLabels":{}};bad.append(a)
        for legacy in ("postgres", "postgresql", "zookeeper", "zk", "etcd", "jdbc",
                       "recoveryDaemon", "recovery_daemon", "legacyPg", "recovery-daemon"):
            a=values();a[legacy]={"enabled": True};bad.append(a)
        a=values();a["provider"]["postgres"]={"enabled": True};bad.append(a)
        a=values();a["voters"][0]["recovery_daemon"]="java";bad.append(a)
        for v in bad:
            with self.subTest(v=v):
                r=render(v)
                self.assertNotEqual(r.returncode,0,r.stdout)

if __name__ == "__main__":
    unittest.main()
