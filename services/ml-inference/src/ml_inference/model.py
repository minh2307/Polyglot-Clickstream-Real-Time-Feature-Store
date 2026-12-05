"""Startup validation and CPU inference for a published model artifact."""

from hashlib import sha256
import json
import math
from pathlib import Path
import re

import numpy as np
import onnxruntime as ort

FEATURES = ("total_views_1h", "search_count_1h", "cart_add_count_24h",
            "view_count_1h", "cart_count_1h", "view_to_cart_rate_1h")
VERSION = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")


def cpu_session(model):
    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    return ort.InferenceSession(model, sess_options=options, providers=["CPUExecutionProvider"])


class Model:
    def __init__(self, directory: Path):
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        binary = (directory / "model.onnx").read_bytes()
        version = manifest.get("model_version")
        threshold = manifest.get("threshold")
        if (not isinstance(version, str) or not VERSION.fullmatch(version)
                or manifest.get("feature_order") != list(FEATURES)
                or type(threshold) not in (int, float) or not 0 <= threshold <= 1
                or sha256(binary).hexdigest() != manifest.get("sha256")):
            raise ValueError("Model version, feature order, threshold or SHA-256 is invalid")
        self.session = cpu_session(binary)
        inputs = self.session.get_inputs()
        outputs = {entry.name: entry for entry in self.session.get_outputs()}
        output = outputs.get(manifest.get("probability_output"))
        if (len(inputs) != 1 or inputs[0].type != "tensor(float)" or len(inputs[0].shape) != 2
                or inputs[0].shape[-1] != len(FEATURES) or inputs[0].shape[0] not in (1, None)
                and not isinstance(inputs[0].shape[0], str)
                or output is None or output.type != "tensor(float)"
                or len(output.shape) != 2 or output.shape[-1] != 2):
            raise ValueError("ONNX schema does not match the score contract")
        self.input = inputs[0].name
        self.output = output.name
        self.version = version
        self.predict([0] * len(FEATURES))

    def predict(self, vector):
        risk = float(self.session.run([self.output], {self.input: np.asarray([vector], dtype=np.float32)})[0][0, 1])
        if not math.isfinite(risk) or not 0 <= risk <= 1:
            raise ValueError("ONNX returned an invalid probability")
        return risk
