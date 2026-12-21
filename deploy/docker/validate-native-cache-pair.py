"""Validate matched cold/warm execution of the canonical heavy BuildKit steps."""
import re
import sys
from pathlib import Path

TERMINAL = "/tmp/pangrova-gflags-build -GNinja"
LAYERS = {
    "system-protobuf-grpc": "SKIP_VELOX=1 pangrova-worker-native/bin/setup-native-build-env.sh",
    "static-system": "RUN bash /workspace/build-static-system-deps.sh",
    "arrow-flight": "RUN PANGROVA_NATIVE_BUILD_PHASE=arrow-flight",
    "velox": "PANGROVA_NATIVE_BUILD_PHASE=velox",
}


def completed_steps(path):
    names = {}
    results = {}
    for line in Path(path).read_text(errors="replace").splitlines():
        if not (match := re.fullmatch(r"#(\d+) (.+)", line)):
            continue
        number, content = match.groups()
        if re.match(r"\[.*\] RUN ", content):
            names[number] = content
        elif content == "CACHED" or re.fullmatch(r"DONE \d+(?:\.\d+)?s", content):
            results[number] = content
    return {command: results[num] for num, command in names.items() if num in results}


def unique(steps, name, fragment):
    entries = [(cmd, state) for cmd, state in steps.items() if fragment in cmd]
    if len(entries) > 1:
        raise ValueError(f"{name}: expected a unique step")
    return entries[0] if entries else (None, None)


def validate(cold, warm):
    cold_final, cold_result = unique(cold, "builder-output", TERMINAL)
    warm_final, warm_result = unique(warm, "builder-output", TERMINAL)
    if (cold_final is None or cold_final != warm_final
            or not cold_result.startswith("DONE ") or warm_result != "CACHED"):
        raise ValueError("builder output: expected the identical terminal step cold DONE and warm CACHED")
    print(f"builder-output: cold {cold_result}; warm {warm_result}")
    for name, fragment in LAYERS.items():
        cold_cmd, cold_state = unique(cold, name, fragment)
        warm_cmd, warm_state = unique(warm, name, fragment)
        if cold_cmd is None or not cold_state.startswith("DONE "):
            raise ValueError(f"{name}: missing genuinely executed cold layer")
        if warm_cmd is not None and (warm_cmd != cold_cmd or warm_state != "CACHED"):
            raise ValueError(f"{name}: warm layer changed or was rebuilt")
        # A terminal result hit can short-circuit the graph. Missing log entries
        # are not direct evidence of an individual warm vertex hit.
        print(f"{name}: cold {cold_state}; warm {warm_state or 'not emitted (terminal cache hit)'}")


def validate_change(cold, changed):
    for name in ("system-protobuf-grpc", "static-system", "velox"):
        cold_cmd, cold_state = unique(cold, name, LAYERS[name])
        cmd, state = unique(changed, name, LAYERS[name])
        if name == "velox":
            if cold_cmd is not None or cmd is None or not state.startswith("DONE "):
                raise ValueError("Velox: expected absent in prefix, executed after perturbation")
            print(f"{name}: {state}")
            continue
        if cold_cmd is None or not cold_state.startswith("DONE "):
            raise ValueError(f"{name}: missing genuinely executed prefix layer")
        if name == "system-protobuf-grpc" and cmd is None:
            # The cached static layer closes this same-stage predecessor chain.
            # Its own log entry may be elided by BuildKit.
            print(f"{name}: not emitted (requires cached static-system descendant)")
            continue
        expected = state is not None and state == "CACHED"
        if cmd != cold_cmd or not expected:
            raise ValueError(f"{name}: unexpected cache behavior under Velox-only source change")
        print(f"{name}: {state}")


if __name__ == "__main__":
    prior, after = map(completed_steps, sys.argv[2:])
    if sys.argv[1] == "pair":
        validate(prior, after)
    elif sys.argv[1] == "invalidation":
        validate_change(prior, after)
    else:
        raise ValueError("Expected pair or invalidation")
