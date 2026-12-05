#!/usr/bin/env python3
"""Require every declared runtime command to have a Native dispatcher case.

A RuntimeCommandType that the protocol or Java declares but the Native
dispatcher never handles is a one-sided contract: the Worker answers
UNKNOWN_COMMAND_TYPE at runtime. The reverse direction is checked as well, so
a dispatcher case cannot outlive its declaration.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROTO = ROOT / "pangrova-protocol/src/main/proto/pangrova/protocol/v2/runtime.proto"
DISPATCHER = ROOT / "pangrova-worker-native/src/command/NativeCommandDispatcher.cpp"

DECLARED = re.compile(r"^\s*(RUNTIME_COMMAND_TYPE_[A-Z0-9_]+)\s*=\s*\d+\s*;", re.MULTILINE)
CASE = re.compile(r"case\s+proto::(RUNTIME_COMMAND_TYPE_[A-Z0-9_]+)\s*:")
EXEMPT = {"RUNTIME_COMMAND_TYPE_UNSPECIFIED"}

# Declared commands whose Native handler does not exist yet. Every entry is a
# known one-sided contract and must be removed once the handler lands.
PENDING_NATIVE_COMMANDS = frozenset({"RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ"})


def declared_commands(proto_text):
    return set(DECLARED.findall(proto_text))


def dispatched_commands(dispatcher_text):
    return set(CASE.findall(dispatcher_text))


def evaluate(proto_text, dispatcher_text, pending=PENDING_NATIVE_COMMANDS):
    declared = declared_commands(proto_text)
    dispatched = dispatched_commands(dispatcher_text)
    errors = []
    for name in sorted(declared - EXEMPT - dispatched - pending):
        errors.append(f"{name} is declared but the Native dispatcher has no case")
    for name in sorted(dispatched - declared):
        errors.append(f"{name} has a Native dispatcher case but is not declared")
    for name in sorted(pending - declared):
        errors.append(f"{name} is pending but not declared")
    for name in sorted(pending & dispatched):
        errors.append(f"{name} is pending but already has a Native dispatcher case")
    return errors


def main():
    errors = evaluate(PROTO.read_text(encoding="utf-8"), DISPATCHER.read_text(encoding="utf-8"))
    if errors:
        print("\n".join(f"FAIL: {error}" for error in errors), file=sys.stderr)
        return 1
    print("PASS: every declared runtime command has a Native dispatcher case")
    return 0


if __name__ == "__main__":
    sys.exit(main())
