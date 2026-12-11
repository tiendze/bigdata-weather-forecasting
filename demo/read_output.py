"""Bridge Vite's read-only routes to local Parquet snapshots."""

import json
from pathlib import Path
import sys

from forecast_data import batch_sample, stream_replay


def main(args):
    mode, raw_path, *options = args
    path = Path(raw_path)
    if not path.exists():
        raise FileNotFoundError(path)
    if mode == "stream":
        return stream_replay(path, station=options[0], latest_files=24)
    if mode == "batch":
        return batch_sample(path, int(options[0]), Path(options[1]) if options[1] else None)
    raise ValueError(f"Unknown mode: {mode}")


if __name__ == "__main__":
    print(json.dumps(main(sys.argv[1:]), allow_nan=False, separators=(",", ":")))
