"""Exact Ray 2.60.1 DeveloperAPI binding; imported only by the optional adapter."""
from functools import partial

from ray.data.block import BlockMetadata
from ray.data.datasource import Datasource, ReadTask

from pangrova.integrations._input import InputShard

from .source import PhysicalRayReadPlan, RayReadPlan, _blocks, _row_limit, _task


class PangrovaDatasource(Datasource):
    def __init__(self, plan: RayReadPlan | PhysicalRayReadPlan):
        super().__init__()
        if not isinstance(plan, (RayReadPlan, PhysicalRayReadPlan)):
            raise TypeError("An exact RayReadPlan is required")
        self._plan = plan

    def estimate_inmemory_data_size(self):
        # Encoded object size and row count do not estimate Arrow buffers.
        return None

    def get_name(self):
        return "PangrovaDataset"

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        # Ray's requested parallelism can vary per execution, but the explicit
        # immutable logical roster cannot. Ray may schedule fewer/more at once.
        if type(parallelism) is not int or parallelism <= 0:
            raise ValueError("Ray parallelism must be positive")
        limit = _row_limit(per_task_row_limit)
        tasks = []
        for shard in self._plan.shards:
            rows = (shard.request.stop - shard.request.start
                    if isinstance(shard, InputShard) and shard.request is not None else None)
            if limit == 0:
                rows = 0
            elif limit is not None and rows is not None:
                rows = min(rows, limit)
            metadata = BlockMetadata(num_rows=rows, size_bytes=None, input_files=None, exec_stats=None)
            tasks.append(ReadTask(partial(_blocks, _task(self._plan, shard), limit), metadata,
                                  schema=self._plan.output_schema, per_task_row_limit=limit))
        return tasks
