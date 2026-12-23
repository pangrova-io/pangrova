"""Optional Ray Data integration; the core client has no Ray dependency."""
from .source import (ORDINAL, PhysicalRayReadPlan, RayReadPlan, datasource,
                     discover_ray_physical_plans, read_dataset)

__all__ = ["ORDINAL", "PhysicalRayReadPlan", "RayReadPlan", "datasource",
           "discover_ray_physical_plans", "read_dataset"]
