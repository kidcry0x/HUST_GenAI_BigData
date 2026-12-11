"""Copy a saved training dataset from the Compose S3 (SeaweedFS) to the kind cluster's S3.

The kind cluster starts with an empty bucket. Instead of rebuilding a dataset from the
MediaWiki API (hours at 150 requests/minute), the dataset the Compose champion was trained on is
copied, so the first ``train`` flow on Kubernetes trains on exactly the same rows.
The cluster S3 is reached through ``kubectl port-forward`` (started by this script).

    python scripts/experiments/k8s_copy_dataset.py --dataset-id b71fcd8d718bcea3
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import load_host_env  # noqa: E402

load_host_env()

from wikipulse.config import get_settings  # noqa: E402
from wikipulse.storage import s3  # noqa: E402
from wikipulse.training.dataset import load_dataset, save_dataset  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--namespace", default="wikipulse")
    parser.add_argument("--service", default="svc/seaweedfs-all-in-one")
    parser.add_argument("--local-port", type=int, default=28333)
    args = parser.parse_args()

    settings = get_settings()
    src = s3.filesystem_from_settings(settings)
    bundle = load_dataset(src, settings.s3_bucket, args.dataset_id)
    print(f"read {args.dataset_id}: train {len(bundle.train)}, valid {len(bundle.valid)} rows")

    forward = subprocess.Popen(  # noqa: S603 - fixed argv, no shell
        ["kubectl", "-n", args.namespace, "port-forward", args.service, f"{args.local_port}:8333"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        time.sleep(4)
        dst = s3.make_filesystem(
            f"http://127.0.0.1:{args.local_port}",
            settings.aws_access_key_id,
            settings.aws_secret_access_key,
        )
        paths = save_dataset(bundle, dst, settings.s3_bucket)
        print("written to the cluster S3:", ", ".join(paths.values()))
    finally:
        forward.terminate()


if __name__ == "__main__":
    main()
