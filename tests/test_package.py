from __future__ import annotations

import importlib.metadata

import tpx3monitor as m


def test_version():
    assert importlib.metadata.version("tpx3monitor") == m.__version__
