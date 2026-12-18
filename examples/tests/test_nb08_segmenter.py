"""NB08's segmenter, on a synthetic chip and a fake ONNX session (no model, no workspace).

The notebook's segmenter cell is run as written. The fake session returns logits for two blobs: one the model is
sure of and one it barely prefers to background. The mean-probability guard must drop a group under its limit and keep
the rest. With the notebook's own limit of 0.10 nothing is dropped, because a pixel labelled field always has a
probability of at least a third. Run:
  gbx:test:notebooks --path test_nb08_segmenter.py
"""

import json
import os
import pathlib

import numpy as np
import pytest

pytest.importorskip("scipy")

NOTEBOOK = pathlib.Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "08_detect_fields.ipynb"


def _segmenter_cell():
    cells = json.loads(NOTEBOOK.read_text())["cells"]
    return next("".join(c["source"]) for c in cells if c["cell_type"] == "code" and "def drop_improbable" in "".join(c["source"]))


class _FakeSession:
    """Logits for a 32 x 32 chip upsampled twice: a sure blob, a barely-field blob, background elsewhere."""

    def run(self, _outputs, feed):
        x = feed["image"]
        assert x.shape == (1, 8, 64, 64) and x.dtype == np.float32
        logits = np.zeros((3, 64, 64), "float32")
        logits[0] = 3.0  # background
        logits[:, 4:24, 4:24] = np.array([0.0, 6.0, 0.0])[:, None, None]  # a blob the model is sure of
        logits[:, 36:56, 36:56] = np.array([0.4, 0.5, 0.45])[:, None, None]  # field wins the argmax with p about 0.34
        return [logits[None]]


def _namespace(min_prob):
    ns = {"os": os, "FTW_RESIZE": 2, "MIN_FIELD_PROB": min_prob, "WEIGHTS": "unused.onnx",
          "FTW_MODEL": {"bytes": 1, "sha256": "x"}, "ORT_THREADS": 1}
    exec(_segmenter_cell(), ns)  # noqa: S102 - the notebook's own cell
    ns["ftw_session"] = lambda: _FakeSession()
    return ns


def _counts():
    return {"chips": 0, "chips_skipped": 0, "valid_px": 0, "c0_px": 0, "c1_px": 0, "c2_px": 0, "low_prob": 0, "model_secs": 0.0}


def _chip():
    return np.ones((32, 32, 8), "float32")


def test_a_group_under_the_limit_is_dropped_and_a_sure_one_kept():
    ns = _namespace(0.5)
    counts = _counts()
    labels = ns["make_segmenter"](counts)(_chip())
    assert labels.shape == (32, 32) and labels.dtype == np.int32
    assert (labels[2:12, 2:12] > 0).all(), "the sure blob is kept"
    assert (labels[18:28, 18:28] == 0).all(), "the blob under 0.5 is dropped"
    assert counts["low_prob"] == 1 and counts["chips"] == 1
    assert counts["c0_px"] + counts["c1_px"] + counts["c2_px"] == counts["valid_px"] == 32 * 32


def test_the_notebooks_own_limit_keeps_both_groups():
    ns = _namespace(0.10)
    counts = _counts()
    labels = ns["make_segmenter"](counts)(_chip())
    assert (labels[2:12, 2:12] > 0).all() and (labels[18:28, 18:28] > 0).all()
    assert len(set(labels[labels > 0].tolist())) == 2, "one label per group"
    assert counts["low_prob"] == 0


def test_a_chip_with_no_valid_pixel_is_skipped():
    ns = _namespace(0.10)
    counts = _counts()
    chip = _chip()
    chip[:] = np.nan
    assert not ns["make_segmenter"](counts)(chip).any()
    assert counts["chips_skipped"] == 1 and counts["valid_px"] == 0


def test_drop_improbable_on_labels_and_probabilities():
    ns = _namespace(0.10)
    labels = np.zeros((6, 6), int)
    labels[0:2, 0:2], labels[4:6, 4:6] = 1, 2
    p = np.full((6, 6), 0.9)
    p[4:6, 4:6] = 0.05
    out, dropped = ns["drop_improbable"](labels, p, 0.10)
    assert dropped == 1 and (out[0:2, 0:2] == 1).all() and (out[4:6, 4:6] == 0).all()
    assert ns["drop_improbable"](np.zeros((3, 3), int), np.ones((3, 3)), 0.1)[1] == 0
