"""Bind each test executable to a newly compiled exact source root and isolated Cargo target."""
import hashlib
import json
from pathlib import Path
import re
import sys

SOURCE="pangrova-metastore/pangrova-metastore-server/crates"

# Keep one explicit allowlist for both the fresh binary audit and the
# mandatory library summaries. The workspace itself is checked separately.
CRATES = (
    "meta-common", "meta-capability", "meta-protocol", "meta-storage",
    "meta-state-machine", "meta-raft", "meta-service", "meta-server",
    "meta-qualification",
)

def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as r:
        for part in iter(lambda:r.read(1024*1024),b""):
            h.update(part)
    return h.hexdigest()

def verify_build(json_log,source_root,target_root,expected):
    if tuple(expected) != CRATES:
        raise ValueError("build provenance must cover the exact MetaServer workspace")
    source_root=source_root.resolve(strict=True)
    target_root=target_root.resolve(strict=True)
    if target_root.is_relative_to(source_root):
        raise ValueError("qualification target must be a separate isolated directory")
    found={}
    for line in json_log.splitlines():
        item=json.loads(line)
        if item.get("reason")!="compiler-artifact" or not item.get("executable") or item.get("profile",{}).get("test") is not True:
            continue
        target=item["target"]
        name=target["name"].replace("_","-")
        if name not in expected or name in found:
            raise ValueError(f"unexpected/duplicate compiled local test executable {name}")
        if item.get("fresh") is not False or target.get("kind")!=["lib"]:
            raise ValueError(f"local test executable not freshly compiled: {name}")
        manifest=Path(item["manifest_path"]).resolve(strict=True)
        src=Path(target["src_path"]).resolve(strict=True)
        if manifest!=(source_root/SOURCE/name/"Cargo.toml").resolve(strict=True):
            raise ValueError(f"local compiler manifest differs from exact checkout: {name}")
        if src!=(source_root/SOURCE/name/"src/lib.rs").resolve(strict=True):
            raise ValueError(f"local compiler source differs from exact checkout: {name}")
        executable=Path(item["executable"]).resolve(strict=True)
        if not executable.is_relative_to(target_root/"debug/deps") or not executable.is_file():
            raise ValueError(f"local executable outside exact fresh target: {name}")
        found[name]={"crate":name,"manifest":str(manifest),"src":str(src),"executable":str(executable),"sha256":sha(executable)}
    if set(found)!=set(expected):
        raise ValueError(f"missing freshly compiled local test executables: {set(expected)-set(found)}")
    return {"source_root":str(source_root),"target_root":str(target_root),"executables":[found[n] for n in expected]}

def verify_run(log,record):
    expected={x["executable"]:x for x in record["executables"]}
    # Cargo logs exact executable paths with or without a relative source path.
    matches=[]
    for line in log.splitlines():
        if "Running unittests " in line:
            m=re.search(r"\(([^)]+)\)\s*$",line)
            if m is None:raise ValueError(f"unparseable actual test executable: {line}")
            path=str(Path(m.group(1)).resolve(strict=True))
            matches.append(path)
    if len(matches)!=len(expected) or set(matches)!=set(expected):
        raise ValueError(f"actual test executable roster differs from fresh build: {matches}")
    for path,item in expected.items():
        if sha(Path(path))!=item["sha256"]:
            raise ValueError(f"actual executable changed after verified build: {item['crate']}")
    print(f"actual exact freshly built source-bound executable(s): {len(matches)}/{len(expected)}")

def verify_cli(json_log,source_root,target_root):
    source_root=source_root.resolve(strict=True);target_root=target_root.resolve(strict=True)
    expected=(source_root/SOURCE/"meta-server"/"src/main.rs").resolve(strict=True)
    manifest=(source_root/SOURCE/"meta-server"/"Cargo.toml").resolve(strict=True)
    matches=[]
    for line in json_log.splitlines():
        item=json.loads(line)
        if item.get("reason")!="compiler-artifact" or not item.get("executable"):
            continue
        if item["target"].get("kind")!=["bin"] or item["target"].get("name")!="meta-server":
            continue
        executable=Path(item["executable"]).resolve(strict=True)
        if item.get("fresh") is not False or item.get("profile",{}).get("test") is not False or Path(item["target"]["src_path"]).resolve(strict=True)!=expected or Path(item["manifest_path"]).resolve(strict=True)!=manifest or executable!=(target_root/"debug/meta-server").resolve(strict=True):
            raise ValueError("actual product CLI source/build/executable provenance differs")
        matches.append(executable)
    if len(matches)!=1:
        raise ValueError("actual product CLI executable missing/duplicate")
    executable=matches[0]
    return {"source":str(expected),"manifest":str(manifest),"executable":str(executable),"sha256":sha(executable)}


if __name__=="__main__":
    if sys.argv[1]=="build":
        _,_,json_log,root,target,evidence,*expected=sys.argv
        report=verify_build(Path(json_log).read_text(),Path(root),Path(target),expected)
        Path(evidence).write_text(json.dumps(report,sort_keys=True,indent=2)+"\n")
        print(f"fresh exact compiler source and executable roster: {len(expected)}/{len(expected)}")
    elif sys.argv[1]=="cli":
        _,_,json_log,root,target,evidence=sys.argv
        report=verify_cli(Path(json_log).read_text(),Path(root),Path(target))
        Path(evidence).write_text(json.dumps(report,sort_keys=True,indent=2)+"\n")
        print("actual freshly built exact product CLI executable")
    elif sys.argv[1]=="cli-run":
        _,_,evidence,result=sys.argv
        report=json.loads(Path(evidence).read_text())
        if sha(Path(report["executable"]))!=report["sha256"] or Path(result).read_text().splitlines()!=["meta-server 0.0.0"]:
            raise ValueError("actual product CLI binary/version result differs")
    elif sys.argv[1]=="run":
        _,_,log,evidence=sys.argv
        verify_run(Path(log).read_text(),json.loads(Path(evidence).read_text()))
    else:
        raise ValueError("unknown build provenance command")
