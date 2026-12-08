from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import torch


def main() -> None:
    visible = os.environ["CUDA_VISIBLE_DEVICES"]
    assigned = os.environ["DW_GPU_UUIDS"]
    if visible != assigned or "," in visible:
        raise RuntimeError(
            f"expected exactly one assigned GPU, visible={visible!r}, assigned={assigned!r}"
        )
    if not torch.cuda.is_available():
        raise RuntimeError("PyTorch cannot use CUDA in the assigned task")
    if torch.cuda.device_count() != 1:
        raise RuntimeError(f"expected one visible CUDA device, got {torch.cuda.device_count()}")

    tensor = torch.arange(1024, dtype=torch.float32, device="cuda:0")
    tensor_sum = float(tensor.sum().item())
    torch.cuda.synchronize()
    result = {
        "attempt_id": os.environ["DW_ATTEMPT_ID"],
        "cwd": os.getcwd(),
        "device_count": torch.cuda.device_count(),
        "device_name": torch.cuda.get_device_name(0),
        "gpu_uuids": assigned,
        "task_id": os.environ["DW_TASK_ID"],
        "tensor_sum": tensor_sum,
        "visible": visible,
        "worker_id": os.environ["DW_WORKER_ID"],
    }
    output_path = Path(os.environ["DW_OUTPUT_DIR"], "result.json")
    output_path.write_text(json.dumps(result, sort_keys=True), encoding="utf-8")
    print(f"single-gpu-smoke stdout: {json.dumps(result, sort_keys=True)}", flush=True)
    print("single-gpu-smoke stderr", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
