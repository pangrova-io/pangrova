"""Opt-in Ray Train + map_batches example using a genuine published fixture.

Use the same authorized fixture module as ray_runtime.py, with projected
nonnull float32 feature and label columns, known unique global ordinals, and
<=1024 rows divisible by world size and batch size. Expected comes from the
independent source fixture. No application checkpoint, model publication or
sink is performed: this is small bounded demonstration, not exactly-once
training or a production model. Ray and Torch must be actually installed.
"""
from __future__ import annotations

import argparse
from functools import partial
import importlib
from math import isfinite
from typing import Optional

import pyarrow as pa
import ray
import ray.data
import ray.train
from ray.train import ScalingConfig, RunConfig
from ray.train.torch import TorchTrainer

from pangrova_ray import ORDINAL, RayReadPlan, read_dataset
from pangrova_ray.inference import PREDICTION, linear_inference_batch


def train_worker(config):
    import torch
    import torch.distributed as dist
    from ray.train.torch import get_device, prepare_model

    torch.set_num_threads(1)
    if dist.get_world_size() != 2:
        raise ValueError("Training fixture requires its exact two ranks")
    # Ray Train alone distributes the dataset. Never apply a second global
    # rank / PyTorch DataLoader sharding layer.
    shard = ray.train.get_dataset_shard("train")
    if shard is None:
        raise RuntimeError("Missing Train-provided dataset shard")
    rows_per_rank = config["rows_per_rank"]
    batches = []
    ids = []
    for batch in shard.iter_torch_batches(batch_size=config["batch_size"], prefetch_batches=1,
            dtypes={ORDINAL: torch.int64, "feature": torch.float32, "label": torch.float32},
            device="cpu", drop_last=False):
        if len(ids) + len(batch[ORDINAL]) > rows_per_rank:
            raise ValueError("Train fixture exceeded its bounded local row count")
        ids.extend(batch[ORDINAL].tolist())
        batches.append((batch["feature"].reshape(-1, 1), batch["label"].reshape(-1, 1)))
    # Validate equal local step counts and the complete stable sample domain
    # prior to optimizer/collective training, rather than silently padding.
    all_ids = [None] * dist.get_world_size()
    dist.all_gather_object(all_ids, ids)
    flat = [value for rank_ids in all_ids for value in rank_ids]
    expected = list(range(config["start"], config["stop"]))
    if any(len(rank_ids) != rows_per_rank for rank_ids in all_ids) or sorted(flat) != expected:
        raise ValueError("Train shard coverage is not disjoint and complete")
    if any(len(x) != config["batch_size"] for x, _ in batches):
        raise ValueError("Unexpected partial Train fixture batch")
    # Independently reconcile the actual feature/label values, not just IDs.
    expected_values = dict((ordinal, (feature, label))
                           for ordinal, feature, label in config["expected_values"])
    actual_values = [(ordinal, float(feature), float(label))
                     for offset, (features, labels) in enumerate(batches)
                     for ordinal, feature, label in zip(
                         ids[offset * config["batch_size"]:(offset + 1) * config["batch_size"]],
                         features.reshape(-1).tolist(), labels.reshape(-1).tolist())]
    if any(expected_values.get(ordinal) != (feature, label) for ordinal, feature, label in actual_values):
        raise ValueError("Training shard values differ from independent source oracle")

    torch.manual_seed(7)
    original = torch.nn.Linear(1, 1)
    reference = torch.nn.Linear(1, 1)
    reference.load_state_dict(original.state_dict())
    model = prepare_model(original)
    optimizer = torch.optim.SGD(model.parameters(), lr=0.001)
    loss_fn = torch.nn.MSELoss()
    device = get_device()
    for features, labels in batches:
        optimizer.zero_grad()
        loss = loss_fn(model(features.to(device)), labels.to(device))
        loss.backward()
        optimizer.step()
    if not torch.isfinite(loss):
        raise ValueError("Training produced nonfinite loss")
    # The concatenated independently known equal-sized rank batches are a
    # CPU oracle for each DDP mean-gradient update. No second sharding layer.
    reference_optimizer = torch.optim.SGD(reference.parameters(), lr=0.001)
    for step in range(len(batches)):
        step_ids = [ordinal for rank_ids in all_ids
                    for ordinal in rank_ids[step * config["batch_size"]:(step + 1) * config["batch_size"]]]
        features = torch.tensor([expected_values[i][0] for i in step_ids], dtype=torch.float32).reshape(-1, 1)
        labels = torch.tensor([expected_values[i][1] for i in step_ids], dtype=torch.float32).reshape(-1, 1)
        reference_optimizer.zero_grad()
        loss_fn(reference(features), labels).backward()
        reference_optimizer.step()
    trained = model.module if hasattr(model, "module") else model
    if any(not torch.allclose(actual.detach().cpu(), expected.detach(), rtol=1e-5, atol=1e-6)
           for actual, expected in zip(trained.parameters(), reference.parameters())):
        raise ValueError("Actual DDP optimizer state differs from independent global batch oracle")
    ray.train.report({"observed_rows": len(flat), "optimizer_steps_per_rank": len(batches),
                      "model_matches_oracle": True, "loss": float(loss.detach().cpu())})


def run(plan: RayReadPlan, expected: pa.Table, *, gpu: bool, storage_path: Optional[str] = None):
    if (not isinstance(plan, RayReadPlan) or plan.selection.mode != "MATERIALIZED"
            or not isinstance(expected, pa.Table)
            or not expected.schema.equals(plan.output_schema, check_metadata=True)
            or not 0 < expected.num_rows <= 1024
            or expected.num_rows != plan.selection.stop - plan.selection.start
            or expected.num_rows % 4 != 0
            or set(expected.schema.names) != {ORDINAL, "feature", "label"}
            or expected[ORDINAL].type != pa.int64()
            or any(expected[col].type != pa.float32() or expected[col].null_count
                   for col in ("feature", "label"))
            or sorted(expected[ORDINAL].to_pylist()) != list(range(plan.selection.start, plan.selection.stop))):
        raise ValueError("Expected a small independent ordered numeric training fixture with equal steps")
    if expected.get_total_buffer_size() > 1024 * 1024:
        raise ValueError("Training example fixture exceeds its bounded buffer budget")
    expected_values = [(row[ORDINAL], row["feature"], row["label"]) for row in expected.to_pylist()]
    if any(not isfinite(feature) or not isfinite(label) for _, feature, label in expected_values):
        raise ValueError("Training example requires finite independent source values")
    concurrency = min(2, plan.selection.budget.max_concurrency)

    # Real Ray map_batches runs the application model; replay is safe because
    # the function only returns a block. Compare by exact sample ID.
    result = read_dataset(plan, concurrency=concurrency).map_batches(
        partial(linear_inference_batch, use_gpu=gpu), batch_format="pyarrow",
        batch_size=2, num_gpus=1 if gpu else 0, concurrency=concurrency)
    blocks = []
    observed_rows = 0
    for block in result.iter_batches(batch_format="pyarrow", batch_size=None):
        observed_rows += block.num_rows
        if observed_rows > expected.num_rows:
            raise ValueError("Inference returned extra fixture rows")
        blocks.append(block)
    actual = pa.concat_tables(blocks).sort_by([(ORDINAL, "ascending")])
    answer = expected.sort_by([(ORDINAL, "ascending")])
    if actual[ORDINAL].to_pylist() != answer[ORDINAL].to_pylist():
        raise ValueError("Inference original ordinal coverage differs from independent fixture")
    if actual[PREDICTION].to_pylist() != [2.0 * x + 1.0 for x in answer["feature"].to_pylist()]:
        raise ValueError("Inference predictions differ from independent fixture oracle")

    trainer = TorchTrainer(train_worker, datasets={"train": read_dataset(plan, concurrency=concurrency)},
        train_loop_config={"rows_per_rank": expected.num_rows // 2, "batch_size": 2,
                           "start": plan.selection.start, "stop": plan.selection.stop,
                           "expected_values": expected_values},
        scaling_config=ScalingConfig(num_workers=2, use_gpu=gpu),
        run_config=RunConfig(storage_path=storage_path) if storage_path is not None else None)
    trained = trainer.fit()
    if (trained.metrics.get("observed_rows") != expected.num_rows
            or trained.metrics.get("optimizer_steps_per_rank") != expected.num_rows // 4
            or trained.metrics.get("model_matches_oracle") is not True):
        raise ValueError("Ray Train terminal metrics lack exact independent model/ordinal evidence")
    print(f"Ray Train/two workers observed {expected.num_rows} exact ordinals, "
          f"map_batches inference exact; {'GPU' if gpu else 'CPU'}; no output commit/checkpoint")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("fixture", help="installed trusted fixture module exporting build()")
    parser.add_argument("--address", default=None)
    parser.add_argument("--gpu", action="store_true")
    parser.add_argument("--storage-path", help="Application-owned local or approved shared Ray Train output directory")
    args = parser.parse_args()
    if ray.__version__ != "2.60.1":
        raise RuntimeError("Exact Ray 2.60.1 required")
    plan, expected = importlib.import_module(args.fixture).build()
    ray.init(address=args.address, num_cpus=None if args.address else 4)
    try:
        run(plan, expected, gpu=args.gpu, storage_path=args.storage_path)
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
