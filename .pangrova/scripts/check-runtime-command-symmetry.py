#!/usr/bin/env python3
"""Require every declared runtime command to have exactly its owning dispatcher.

A RuntimeCommandType that the protocol or Java declares but the Native
dispatcher never handles is a one-sided contract: the Worker answers
UNKNOWN_COMMAND_TYPE at runtime. The reverse direction is checked as well, so
a dispatcher case cannot outlive its declaration. The exact local retirement
acknowledgement has a different owner: the Worker host clears the replay
receipt after Native has retired its resources. It must not re-enter Native.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROTO = ROOT / "pangrova-protocol/src/main/proto/pangrova/protocol/v2/runtime.proto"
DISPATCHER = ROOT / "pangrova-worker-native/src/command/NativeCommandDispatcher.cpp"
WORKER = ROOT / "pangrova-worker/src/main/java/org/pangrova/worker/dataset"
HOST_DISPATCHER = WORKER / "NativeLanceStageControl.java"
HOST_INGRESS = WORKER / "NativeDatasetControlService.java"
STAGE_CODEC = ROOT / ("pangrova-protocol/src/main/java/org/pangrova/protocol/"
                      "catalog/LanceBlobStageControlCodec.java")

DECLARED = re.compile(r"^\s*(RUNTIME_COMMAND_TYPE_[A-Z0-9_]+)\s*=\s*\d+\s*;", re.MULTILINE)
CASE = re.compile(r"case\s+proto::(RUNTIME_COMMAND_TYPE_[A-Z0-9_]+)\s*:")
EXEMPT = {"RUNTIME_COMMAND_TYPE_UNSPECIFIED"}
HOST_RETIREMENT_ACK = "RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT"
HOST_ACK_CASE = re.compile(
    r"if\s*\(type\s*==\s*RuntimeCommandType\."
    + HOST_RETIREMENT_ACK
    + r"\)\s*\{\s*return\s+acknowledgeRetirement\(request\);\s*\}")
HOST_STAGE_ROUTE = re.compile(
    r"if\s*\(LanceBlobStageControlCodec\.isStageCommand\(command\.getCommandType\(\)\)\)"
    r"\s*\{\s*return\s+blobStages\.execute\(command\);\s*\}")
HOST_ACK_ADMISSION = re.compile(HOST_RETIREMENT_ACK + r"\s*->\s*validateBlobStage\(command\)")
HOST_ACK_CODEC = re.compile(HOST_RETIREMENT_ACK + r"\s*->\s*true\s*;")


def declared_commands(proto_text):
    return set(DECLARED.findall(proto_text))


def dispatched_commands(dispatcher_text):
    return set(CASE.findall(dispatcher_text))


def evaluate(proto_text, dispatcher_text, host_text="", ingress_text="", codec_text=""):
    declared = declared_commands(proto_text)
    dispatched = dispatched_commands(dispatcher_text)
    errors = []
    # This is a concrete, separately checked Worker-host route, not a
    # blanket exception for commands without native coverage.
    host_ack_route = (HOST_ACK_CASE.search(host_text)
                      and HOST_STAGE_ROUTE.search(ingress_text)
                      and HOST_ACK_ADMISSION.search(ingress_text)
                      and HOST_ACK_CODEC.search(codec_text))
    if host_ack_route and HOST_RETIREMENT_ACK not in declared:
        errors.append(f"{HOST_RETIREMENT_ACK} has a Worker host route but is not declared")
    if HOST_RETIREMENT_ACK in declared:
        if not host_ack_route:
            errors.append(f"{HOST_RETIREMENT_ACK} has no complete Worker host route")
        if HOST_RETIREMENT_ACK in dispatched:
            errors.append(f"{HOST_RETIREMENT_ACK} must not have a Native dispatcher case")
    for name in sorted(declared - EXEMPT - {HOST_RETIREMENT_ACK} - dispatched):
        errors.append(f"{name} is declared but the Native dispatcher has no case")
    for name in sorted(dispatched - declared):
        errors.append(f"{name} has a Native dispatcher case but is not declared")
    return errors


def main():
    errors = evaluate(PROTO.read_text(encoding="utf-8"),
                      DISPATCHER.read_text(encoding="utf-8"),
                      HOST_DISPATCHER.read_text(encoding="utf-8"),
                      HOST_INGRESS.read_text(encoding="utf-8"),
                      STAGE_CODEC.read_text(encoding="utf-8"))
    if errors:
        print("\n".join(f"FAIL: {error}" for error in errors), file=sys.stderr)
        return 1
    print("PASS: every declared runtime command has its owning dispatcher route")
    return 0


if __name__ == "__main__":
    sys.exit(main())
