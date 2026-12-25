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

def values(count=3, mode="serve"):
    voters = []
    for i in range(count):
        v = {"name": f"voter-{i}", "secretName": f"voter-{i}-issued", "mode": mode}
        if mode in ("fresh-root", "resume-root"):
            v.update(bootstrapManifestSecret="signed-original-root", bootstrapGenesisSecret="signed-original-genesis")
        voters.append(v)
    return {
        "candidateOnly": True,
        "image": "registry.invalid/pangrova-meta@sha256:" + "a" * 64,
        "allowSingleVoter": count == 1,
        "voters": voters,
        "provider": {"cidrs": ["192.0.2.7/32"], "port": 443},
        "providerCallback": {"namespace": "candidate-provider", "podLabels": {"pangrova.io/root-provider": "true"}},
        "operatorSignerSha256Hex": "b"*64 if mode in ("fresh-root","resume-root") else "",
    }

def render(v):
    # JSON is valid YAML, no secrets are present in the chart input.
    return subprocess.run([HELM, "template", "pangrova-meta-test", str(CHART), "--namespace",
                           "candidate-system", "--kube-version", "1.32.0", "--values", "-"],
                          input=json.dumps(v), text=True, capture_output=True, timeout=30)

class Render(unittest.TestCase):
    def test_default_refuses_activation(self):
        self.assertNotEqual(render({}).returncode, 0)

    def test_exact_voter_topology_and_fail_closed_readiness(self):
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
                    self.assertEqual(next(v for v in pod["volumes"] if v["name"] == "private-input")["emptyDir"]["medium"], "Memory")
                    container = pod["containers"][0]
                    self.assertEqual(container["readinessProbe"]["exec"]["command"], ["/bin/sh", "-c", "exit 1"])
                    self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
                    self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
                    self.assertIn("exec /usr/local/bin/meta-server serve ", container["args"][0])
                    self.assertNotIn("fresh-root", container["args"][0])
                    self.assertEqual([m["mountPath"] for m in container["volumeMounts"]], ["/pangrova-meta-input","/pangrova-meta-data"])
                    self.assertTrue(container["volumeMounts"][0]["readOnly"])
                    self.assertNotIn("issued-input", [m["name"] for m in container["volumeMounts"]])
                    for port in container["ports"]:
                        self.assertNotIn("hostPort", port)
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
                self.assertNotIn("postgres", r.stdout.lower())
                self.assertNotIn("zookeeper", r.stdout.lower())
                self.assertNotIn("etcd", r.stdout.lower())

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

    def test_bad_inputs_rejected(self):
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
        a=values();a["postgres"]={"enabled":True};bad.append(a)
        for v in bad:
            with self.subTest(v=v):
                r=render(v)
                self.assertNotEqual(r.returncode,0,r.stdout)

if __name__ == "__main__":
    unittest.main()
