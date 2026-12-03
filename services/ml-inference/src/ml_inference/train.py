"""Train a temporal LightGBM split and verify an exported CPU ONNX model."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import tempfile

import lightgbm as lgb
import numpy as np
from onnxmltools import convert_lightgbm
from onnxmltools.convert.common.data_types import FloatTensorType

from .model import FEATURES, VERSION, cpu_session


def _time(value):
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        raise ValueError("Training timestamps require an explicit timezone")
    return ts


def train(dataset: Path, output: Path, version: str, threshold: float = .5):
    if not VERSION.fullmatch(version) or not 0 <= threshold <= 1:
        raise ValueError("Invalid model version or threshold")
    pit = json.loads(dataset.with_name(dataset.name + ".manifest.json").read_text())
    raw = dataset.read_bytes()
    if (pit.get("feature_order") != list(FEATURES) or pit.get("dataset_sha256") != sha256(raw).hexdigest()
            or type(pit.get("snapshot_id")) is not int or pit["snapshot_id"] <= 0 or not pit.get("labels_as_of")):
        raise ValueError("Training requires verified PIT data with a pinned snapshot and observed labels")
    observed = _time(pit["labels_as_of"])
    rows = []
    seen = set()
    for line in raw.splitlines():
        row = json.loads(line)
        if row["anchor_event_type"] not in {"add_to_cart", "checkout_started"} or row["label"] is None:
            continue
        anchor = (row["anchor_event_id"], row["product_id"])
        if anchor in seen:
            raise ValueError("Duplicate training anchor")
        seen.add(anchor)
        as_of, available = _time(row["as_of"]), _time(row["label_available_at"])
        if type(row["label"]) is not int or row["label"] not in (0, 1) or not as_of <= available <= observed:
            raise ValueError("Invalid label or observation time")
        vector = [row[key] for key in FEATURES]
        if any(type(value) not in (int, float) for value in vector) or not np.all(np.isfinite(vector)) or min(vector) < 0:
            raise ValueError("Invalid training feature vector")
        rows.append((as_of, available, vector, row["label"]))
    times = sorted({row[0] for row in rows})
    if len(times) < 2:
        raise ValueError("PIT data needs at least two distinct anchor times")
    split = times[max(1, min(len(times) - 1, len(times) * 4 // 5))]
    training = [row for row in rows if row[0] < split and row[1] < split]
    evaluation = [row for row in rows if row[0] >= split]
    if {row[3] for row in training} != {0, 1}:
        raise ValueError("Both labels must be observable on the training side of the split")
    x_train = np.asarray([row[2] for row in training], dtype=np.float32)
    x_eval = np.asarray([row[2] for row in evaluation], dtype=np.float32)
    estimator = lgb.LGBMClassifier(n_estimators=24, num_leaves=7, min_child_samples=2, random_state=9,
                                  n_jobs=2, verbosity=-1)
    estimator.fit(x_train, [row[3] for row in training])
    model = convert_lightgbm(estimator, initial_types=[("features", FloatTensorType([None, len(FEATURES)]))],
                             target_opset=15, zipmap=False).SerializeToString()
    session = cpu_session(model)
    probabilities = next(out.name for out in session.get_outputs() if out.type == "tensor(float)")
    predicted = session.run([probabilities], {session.get_inputs()[0].name: x_eval})[0][:, 1]
    expected = estimator.predict_proba(x_eval)[:, 1]
    delta = float(np.max(np.abs(expected - predicted)))
    if not np.isfinite(delta) or delta > .0001:
        raise ValueError(f"ONNX probability parity failed: {delta:.8g}")
    manifest = {"model_version": version, "feature_order": FEATURES, "sha256": sha256(model).hexdigest(),
                "threshold": threshold, "probability_output": probabilities,
                "snapshot_id": pit["snapshot_id"], "dataset_sha256": pit["dataset_sha256"],
                "split_at": split.isoformat(), "train_rows": len(training), "evaluation_rows": len(evaluation),
                "max_probability_delta": delta}
    # Publish a new version as a directory rename, so inference cannot see a partial bundle.
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise FileExistsError(f"Choose a new model directory: {output}")
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        stage = Path(temp) / "bundle"
        stage.mkdir()
        (stage / "model.onnx").write_bytes(model)
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        stage.rename(output)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--threshold", type=float, default=.5)
    args = parser.parse_args()
    print(json.dumps(train(args.dataset, args.output, args.model_version, args.threshold)))


if __name__ == "__main__":
    main()
