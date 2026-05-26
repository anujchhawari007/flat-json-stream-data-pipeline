"""Mid-term CNN-BiLSTM (BRD §5.2) — training entrypoint scaffold.

Production training happens via a SageMaker Estimator pointed at
``s3://nashalpha-curated/training/midterm/``. This file is the
SageMaker training-script contract: it must expose a ``main()``
that consumes ``SM_CHANNEL_TRAINING`` and writes the artefact to
``SM_MODEL_DIR``.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)


def train(input_dir: str, output_dir: str) -> dict:
    """Stub trainer — production code calls into a torch/keras model.

    Returns a metrics dict that SageMaker stores against the training job.
    """
    logger.info("Training mid-term CNN-BiLSTM on %s → %s", input_dir, output_dir)
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    # Production training would write model.pt / model.h5 here.
    (Path(output_dir) / "model_metadata.json").write_text(
        json.dumps({"framework": "stub", "trained_on": input_dir})
    )
    return {"validation_mae": 0.0, "validation_directional_accuracy": 0.0}


def main() -> None:  # pragma: no cover
    train(
        input_dir=os.environ.get("SM_CHANNEL_TRAINING", "/opt/ml/input/data/training"),
        output_dir=os.environ.get("SM_MODEL_DIR", "/opt/ml/model"),
    )


if __name__ == "__main__":  # pragma: no cover
    main()
