"""Bind each test executable to a newly compiled exact source root and isolated Cargo target."""
import hashlib
import json
from pathlib import Path
import re
import sys

PROBE=".pangrova/metastore-v17/qualification/actual-store"
SOURCE="pangrova-metastore/pangrova-metastore-server/crates"

def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as r:
        for part in iter(lambda:r.read(1024*1024),b""):
            h.update(part)
    return h.hexdigest()

def verify_build(json_log,source_root,target_root,expected):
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
        if manifest!=(source_root/PROBE/"crates"/name/"Cargo.toml").resolve(strict=True):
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

if __name__=="__main__":
    if sys.argv[1]=="build":
        _,_,json_log,root,target,evidence,*expected=sys.argv
        report=verify_build(Path(json_log).read_text(),Path(root),Path(target),expected)
        Path(evidence).write_text(json.dumps(report,sort_keys=True,indent=2)+"\n")
        print(f"fresh exact compiler source and executable roster: {len(expected)}/{len(expected)}")
    elif sys.argv[1]=="run":
        _,_,log,evidence=sys.argv
        verify_run(Path(log).read_text(),json.loads(Path(evidence).read_text()))
    else:
        raise ValueError("unknown build provenance command")
