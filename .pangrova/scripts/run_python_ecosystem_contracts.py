"""Run actual installed sibling contracts; fail missing suites, errors or skips."""
import argparse
import importlib
import importlib.metadata as metadata
import os
from pathlib import Path
import site
import subprocess
import sys
import unittest

PINS = {"ray": "2.60.1", "daft": "0.7.26"}
REQUIRED = {
    "ray": {"test_source.py", "test_physical_source.py", "test_inference.py", "test_tls_source.py", "test_receipt_sink.py", "test_train_inference.py"},
    "daft": {"test_bridge.py", "test_projection.py", "test_daft_contract.py", "test_tls_source.py", "test_physical_source.py", "test_receipt_sink.py"},
}


def assert_installed(adapter):
    assert sys.flags.isolated and sys.prefix != sys.base_prefix
    roots = tuple(Path(p).resolve() for p in site.getsitepackages())
    for module_name, distribution, pin in (
        ("pangrova", "pangrova", "0.1.0.dev0"),
        ("pangrova_" + adapter, "pangrova-" + adapter, "0.1.0.dev0"),
        (adapter, adapter, PINS[adapter]),
        ("pyarrow", "pyarrow", "20.0.0"),
    ):
        module = importlib.import_module(module_name)
        origin = Path(module.__file__).resolve()
        if not any(origin.is_relative_to(root) for root in roots):
            raise RuntimeError(f"{module_name} not imported from installed venv: {origin}")
        if metadata.version(distribution) != pin:
            raise RuntimeError(f"{distribution} differs from its qualified version")
        print(f"{distribution} {pin} installed from {origin}")
    # Force actual framework's public data interface import, not merely metadata.
    if adapter == "ray":
        importlib.import_module("ray.data")
        importlib.import_module("ray.train")
        torch = importlib.import_module("torch")
        if (not any(Path(torch.__file__).resolve().is_relative_to(root) for root in roots)
                or torch.__version__ != "2.5.1+cpu" or torch.version.cuda is not None):
            raise RuntimeError("Ray Train qualification requires installed official CPU Torch 2.5.1")
    else:
        importlib.import_module("daft.io.source")
        # This is official Ray for Daft's optional runner, not the independent
        # pangrova-ray distribution. Respect Daft's upstream <2.60 bound.
        ray = importlib.import_module("ray")
        if (not any(Path(ray.__file__).resolve().is_relative_to(root) for root in roots)
                or metadata.version("ray") != "2.59.0"
                or importlib.util.find_spec("pangrova_ray") is not None):
            raise RuntimeError("Daft distributed qualification requires its own compatible official Ray 2.59.0")


def run(contracts, required):
    present = {path.name for path in contracts.glob("test_*.py")}
    if not required <= present:
        raise SystemExit(f"Missing required ecosystem suites: {sorted(required - present)}")
    for name in sorted(required):
        loader = unittest.TestLoader()
        suite = loader.discover(str(contracts), pattern=name)
        if loader.errors or not suite.countTestCases():
            raise SystemExit(f"Required ecosystem suite did not load: {name}")
    loader = unittest.TestLoader()
    suite = loader.discover(str(contracts), pattern="test_*.py")
    if loader.errors or not suite.countTestCases():
        raise SystemExit("Failed to discover ecosystem contracts")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful() or result.skipped or result.expectedFailures:
        raise SystemExit("Installed ecosystem contracts failed, skipped or were unqualified")


def ray_native_boundary():
    """Real optional Ray API binding; no server, network data or fake ACK."""
    import pyarrow as pa
    import ray
    from ray.data.datasource import ReadTask
    from pangrova.dataset import DatasetSourceVersion, MaterializedDatasetManifest
    from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
    from pangrova_ray.source import RayReadPlan, datasource, read_dataset

    schema = pa.schema([pa.field("sample", pa.int64())])
    factory = WorkerClientFactory("qualification_only_worker", "connect")
    budget = ReadBudget(10, 4096, 4, 2, 10)

    def plan(rows):
        manifest = MaterializedDatasetManifest(
            "c", "s", "d", 1, "a" * 64, "b" * 64, "1", ("sample",),
            rows, 4102444800000, (DatasetSourceVersion("c.s.src", "lance", "1"),))
        selection = InputSelection(manifest, "MATERIALIZED", ("sample",), budget, 0, rows)
        return RayReadPlan(selection, factory, schema, 1, 1024)

    source = datasource(plan(2))
    tasks = source.get_read_tasks(1)
    if len(tasks) != 1 or not isinstance(tasks[0], ReadTask):
        raise RuntimeError("Real Ray datasource binding failed")
    # Run the real typed-empty public adapter branch on a fresh local Ray
    # runtime; no worker factory call, fake records or live server.
    try:
        ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False)
        if read_dataset(plan(0)).take_all() != []:
            raise RuntimeError("Typed-empty Ray Dataset returned unexpected rows")
    finally:
        ray.shutdown()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("adapter", choices=sorted(PINS))
    p.add_argument("contracts", type=Path)
    args = p.parse_args()
    if args.adapter == "daft":
        os.environ["DAFT_RUNNER"] = "native"
    assert_installed(args.adapter)
    run(args.contracts.resolve(), REQUIRED[args.adapter])
    if args.adapter == "ray":
        ray_native_boundary()
    else:
        import daft
        if daft.get_or_infer_runner_type() != "native":
            raise RuntimeError("Daft native optimizer contracts did not use the native runner")
        # Native optimizer tests have already locked the process's runner.
        # Execute the real Ray-backed Daft fixture in a fresh installed process.
        subprocess.run([sys.executable, "-I", str(args.contracts.resolve() / "daft_distributed_fixture.py")],
                       check=True, timeout=240,
                       env={name: value for name, value in os.environ.items() if name != "DAFT_RUNNER"})
    # Detect test-side source shadowing, not just initial successful imports.
    assert_installed(args.adapter)


if __name__ == "__main__":
    main()
