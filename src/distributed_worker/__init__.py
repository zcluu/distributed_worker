"""Public package surface for DistributedWorker."""

from distributed_worker.client import Client
from distributed_worker.domain.task_spec import TaskSpec

__all__ = ["Client", "TaskSpec", "__version__"]

__version__ = "0.1.0"
