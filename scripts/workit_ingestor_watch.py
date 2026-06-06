import os
import time
from pathlib import Path

from workit_ingestor import ingest_latest_dataset, resolve_dataset_dir


def main():
    dataset_dir = resolve_dataset_dir()
    state_file = Path(
        os.environ.get(
            "WORKIT_INGESTOR_STATE_FILE",
            "/home/iceberg/state/workit_ingestor_state.json",
        )
    )
    poll_interval = int(os.environ.get("WORKIT_INGESTOR_POLL_INTERVAL_SECONDS", "300"))

    while True:
        try:
            ingest_latest_dataset(dataset_dir, state_file)
        except Exception as exc:
            print(f"Workit ingestor failed: {exc}", flush=True)

        time.sleep(poll_interval)


if __name__ == "__main__":
    main()
