"""Config loader: pipeline.yaml + optional override file + env overrides.
Env override format:  PIPELINE__spark__silver__trigger="5 seconds"
"""
from __future__ import annotations
import copy, os
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]
_CFG = None


def _merge(a: dict, b: dict) -> dict:
    out = copy.deepcopy(a)
    for k, v in (b or {}).items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def load(force: bool = False) -> dict:
    global _CFG
    if _CFG is not None and not force:
        return _CFG
    cfg = yaml.safe_load(Path(os.environ.get("PIPELINE_CONFIG", ROOT / "config/pipeline.yaml")).read_text())
    if os.environ.get("PIPELINE_OVERRIDES"):
        cfg = _merge(cfg, yaml.safe_load(Path(os.environ["PIPELINE_OVERRIDES"]).read_text()))
    for key, raw in os.environ.items():
        if key.startswith("PIPELINE__"):
            path = key.split("__")[1:]
            node = cfg
            for p in path[:-1]:
                node = node.setdefault(p, {})
            node[path[-1]] = yaml.safe_load(raw)
    _CFG = cfg
    return cfg


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None:
        raise KeyError(f"missing env {name}")
    return v
