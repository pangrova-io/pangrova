"""Opt-in bounded trusted PyTorch DDP qualification against exact original Dataset reads.

An operator supplies a fixture module with build() returning
(selection, named_worker_local_factory, expected_ids, id_column, origin).
The independent expected values cover only a small ordered immutable fixture.
Run through torchrun with a trusted process group, not an untrusted peer or
production dataset. No external deployment, credential discovery, output
publication, checkpoint advancement, or throughput claim is made here.
"""
from __future__ import annotations

import argparse
from datetime import timedelta
import hashlib
from importlib import import_module
import json
import os
import socket

import torch

from pangrova.integrations import InputSelection, WorkerClientFactory
from pangrova.integrations.torch import PangrovaIterableDataset


def validate_fixture(selection, factory, expected_ids, id_column, origin, logical_shards, world):
    """Check the independent bounded fixture contract before any training read."""
    if (not isinstance(selection, InputSelection) or selection.mode != "MATERIALIZED"
            or not isinstance(factory, WorkerClientFactory)
            or type(id_column) is not str or selection.projection != (id_column,)
            or type(origin) is not int or not -(1 << 63) <= origin < (1 << 63)
            or type(world) is not int or not 2 <= world <= 16
            or type(logical_shards) is not int or not world <= logical_shards <= 4096
            or logical_shards % world or world > selection.budget.max_concurrency
            or type(expected_ids) not in (tuple, list)):
        raise ValueError("Exact bounded ordered DDP fixture, named factory and fixed equal shard counts required")
    count = selection.stop - selection.start
    if (not logical_shards <= count <= 4096 or count % logical_shards
            or len(expected_ids) != count
            or any(type(value) is not int or not -(1 << 63) <= value < (1 << 63)
                   or not -1024 <= value - origin <= 1024 for value in expected_ids)
            or len(set(expected_ids)) != count):
        raise ValueError("Independent unique BIGINT fixture, equal-size shards and bounded exact values required")
    return tuple(expected_ids)


def rank_shards(selection, expected_ids, logical_shards, world, rank):
    if type(rank) is not int or not 0 <= rank < world:
        raise ValueError("Original distributed rank is invalid")
    result = []
    for index in range(rank, logical_shards, world):
        shard = selection.shard(index, logical_shards)
        start, stop = shard.request.start, shard.request.stop
        result.append((shard.shard_id, start, stop,
                       expected_ids[start - selection.start:stop - selection.start]))
    return tuple(result)


def local_rank_batches(selection, factory, expected_ids, id_column, logical_shards, world, rank):
    """Qualify at most one bounded exact fixture, not a driver-wide corpus."""
    expected = rank_shards(selection, expected_ids, logical_shards, world, rank)
    observed = {}
    expected_shards = {item[0] for item in expected}
    for draft in torch.utils.data.DataLoader(
            PangrovaIterableDataset(selection, factory, shard_count=logical_shards),
            batch_size=None, num_workers=0):
        shard_id = draft["shard_id"]
        if shard_id not in expected_shards:
            raise ValueError("Unexpected original rank shard")
        batch = draft["columns"][id_column]
        if batch["values"].dtype != torch.int64 or not batch["valid"].all():
            raise ValueError("Independent fixture requires non-null exact BIGINT values")
        values = batch["values"].tolist()
        if len(values) != draft["stop"] - draft["start"]:
            raise ValueError("Original draft position differs from exact values")
        for position, value in zip(range(draft["start"], draft["stop"]), values, strict=True):
            key = (shard_id, position)
            if key in observed:
                raise ValueError("Duplicated original rank position")
            observed[key] = value
    result = []
    for shard_id, start, stop, independent in expected:
        actual = tuple(observed.pop((shard_id, position), None) for position in range(start, stop))
        if actual != independent:
            raise ValueError("Actual original per-rank data differs from independent exact fixture")
        result.append(actual)
    if observed:
        raise ValueError("Unexpected original rank data")
    return tuple(result)


def _model(device):
    model = torch.nn.Linear(1, 1, bias=False, dtype=torch.float64, device=device)
    with torch.no_grad():
        model.weight.fill_(0.25)
    return model


def _step(model, optimizer, values, origin, device):
    # Python integer subtraction is exact even at the BIGINT endpoints.
    inputs = torch.tensor([value - origin for value in values], device=device,
                          dtype=torch.float64).reshape(-1, 1)
    optimizer.zero_grad()
    (model(inputs) - 2 * inputs).square().mean().backward()
    optimizer.step()


def qualify(selection, factory, expected_ids, id_column, origin, *, logical_shards,
            minimum_observed_hosts, device):
    """Existing initialized trusted torchrun group; one step per fixed equal logical shard."""
    dist = torch.distributed
    if not dist.is_initialized():
        raise ValueError("An actual initialized trusted torchrun process group is required")
    rank, world = dist.get_rank(), dist.get_world_size()
    expected_ids = validate_fixture(selection, factory, expected_ids, id_column, origin, logical_shards, world)
    if type(minimum_observed_hosts) is not int or not 1 <= minimum_observed_hosts <= world:
        raise ValueError("Exact bounded observed host requirement")
    device = torch.device(device)
    if device.type == "cuda":
        if device.index is None or not torch.cuda.is_available() or dist.get_backend() != "nccl":
            raise ValueError("GPU qualification requires actual CUDA and NCCL, no CPU fallback")
        torch.cuda.set_device(device)
    elif device.type != "cpu" or dist.get_backend() != "gloo":
        raise ValueError("CPU qualification requires actual Gloo")
    batches = local_rank_batches(selection, factory, expected_ids, id_column, logical_shards, world, rank)
    source = [{"sourceId": item.source_id, "format": item.format, "snapshot": item.snapshot}
              for item in selection.manifest.source_versions]
    host = hashlib.sha256(socket.gethostname().encode("utf-8")).hexdigest()
    local = (selection.selection_digest, source, batches, host, device.type)
    prepared = [None] * world
    # Trusted qualification peers only. This bounded object collective is not
    # a credentials carrier, durable ledger, corpus materialization, or model distribution.
    dist.all_gather_object(prepared, local)
    for other_rank, item in enumerate(prepared):
        expected = tuple(shard[3] for shard in rank_shards(selection, expected_ids, logical_shards, world, other_rank))
        if item[:3] != (selection.selection_digest, source, expected) or item[4] != device.type:
            raise ValueError("Distributed ranks did not read the same exact immutable fixture assignment")
    if len({item[3] for item in prepared}) < minimum_observed_hosts:
        raise ValueError("Fewer distinct observed host identities than the qualification plan")
    model = _model(device)
    ddp = torch.nn.parallel.DistributedDataParallel(
        model, device_ids=[device.index] if device.type == "cuda" else None)
    optimizer = torch.optim.SGD(ddp.parameters(), lr=0.01, momentum=0.75)
    for batch in batches:
        _step(ddp, optimizer, batch, origin, device)
    local_state = [model.weight.item(), optimizer.state[model.weight]["momentum_buffer"].item()]
    outputs = [None] * world
    dist.all_gather_object(outputs, local_state)
    # Independent reference uses the original expected global rows at each
    # logical step, never the distributed observations or inferred padding.
    reference = _model(torch.device("cpu"))
    ref_optimizer = torch.optim.SGD(reference.parameters(), lr=0.01, momentum=0.75)
    expected_ranks = [rank_shards(selection, expected_ids, logical_shards, world, r) for r in range(world)]
    for step in range(logical_shards // world):
        global_values = tuple(value for shards in expected_ranks for value in shards[step][3])
        _step(reference, ref_optimizer, global_values, origin, torch.device("cpu"))
    wanted = torch.tensor([reference.weight.item(),
                           ref_optimizer.state[reference.weight]["momentum_buffer"].item()], dtype=torch.float64)
    tolerance = 1e-11 if device.type == "cuda" else 1e-13
    for output in outputs:
        torch.testing.assert_close(torch.tensor(output, dtype=torch.float64), wanted,
                                   rtol=tolerance, atol=tolerance)
    if rank == 0:
        return {"ids": [[value for batch in item[2] for value in batch] for item in prepared],
                "steps_per_rank": [len(item[2]) for item in prepared], "source_versions": source,
                "model_and_momentum_match_reference": True,
                "observed_host_identities": len({item[3] for item in prepared}),
                "device": device.type, "physical_host_independence_proven": False}
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture_module", help="Trusted operator-supplied importable module implementing build()")
    parser.add_argument("--logical-shards", type=int, required=True)
    parser.add_argument("--minimum-observed-hosts", type=int, default=2)
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    if not 1 <= args.timeout <= 300:
        parser.error("Use an explicit bounded process-group timeout")
    required = ("RANK", "WORLD_SIZE", "LOCAL_RANK", "MASTER_ADDR", "MASTER_PORT")
    if any(name not in os.environ for name in required):
        parser.error("Launch through an actual authorized torchrun rendezvous")
    backend = "nccl" if args.device == "cuda" else "gloo"
    if args.device == "cuda":
        if not torch.cuda.is_available() or not torch.distributed.is_nccl_available():
            parser.error("Actual CUDA/NCCL support required")
        device = torch.device("cuda", int(os.environ["LOCAL_RANK"]))
        torch.cuda.set_device(device)
    else:
        device = torch.device("cpu")
    selection, factory, expected_ids, id_column, origin = import_module(args.fixture_module).build()
    validate_fixture(selection, factory, expected_ids, id_column, origin, args.logical_shards,
                     int(os.environ["WORLD_SIZE"]))
    torch.distributed.init_process_group(backend, timeout=timedelta(seconds=args.timeout))
    try:
        report = qualify(selection, factory, expected_ids, id_column, origin,
                         logical_shards=args.logical_shards, minimum_observed_hosts=args.minimum_observed_hosts,
                         device=device)
        if report is not None:
            print("PANGROVA_DDP_RESULT=" + json.dumps(report), flush=True)
    finally:
        torch.distributed.destroy_process_group()


if __name__ == "__main__":
    main()
