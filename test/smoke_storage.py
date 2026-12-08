"""Storage helpers shared by the smoke tests.

A server creates its Raft storage only with --initialize and refuses it when
storage exists (docs/durable-state.md, "Lost storage"). These smoke tests never
delete a node's storage, so a node without storage is starting for the first
time. smoke_lost_storage.py checks the refusals themselves.
"""

import pathlib


def has_storage(cwd, node_id, base="state"):
    """Whether node_id has Raft storage (durable or legacy) under base in cwd."""
    directory = pathlib.Path(cwd)
    durable = f"{base}.durable.{node_id}"
    if any((directory / f"{base}.{kind}.{node_id}").exists() for kind in ("entries", "index", "state")):
        return True
    return any(p.name == durable or p.name.startswith(durable + ".") for p in directory.iterdir())


def initialize_if_new(cwd, node_id, base="state"):
    """["--initialize"] for a node's first start in cwd, else []."""
    return [] if has_storage(cwd, node_id, base) else ["--initialize"]
