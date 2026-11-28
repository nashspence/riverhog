"""Preserve exact synthetic provenance while regenerating deterministic payloads.

This is research fixture packaging, outside all measured product operations.
The container stores no recovery secrets. All original per-object hashes and the
input-inventory hash are verified when materializing a frozen fixture.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from dataset import safe_name


def freeze(source, destination):
    source, destination = Path(source), Path(destination)
    destination.mkdir(parents=True, exist_ok=False)
    for name in ("source_spec.json", "inventory.jsonl", "setup-evidence.json"):
        (destination / name).write_bytes((source / name).read_bytes())
    data = {
        "format": "riverhog-minimal-core-frozen-input/v1",
        "metadata_utf8": {},
        "payload_recipes": {},
    }
    for line in (source / "inventory.jsonl").read_bytes().splitlines():
        row = json.loads(line)
        if row["kind"] == "payload":
            index = int(row["artifact_id"], 16) - 1
            data["payload_recipes"][row["source"]] = {
                "algorithm": "shake256",
                "seed": f"riverhog-minimal-core-payload-v1:{index}",
                "bytes": row["bytes"],
                "sha256": row["sha256"],
            }
        else:
            data["metadata_utf8"][row["source"]] = (source / row["source"]).read_text()
    (destination / "objects.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def restore(source, destination):
    source, destination = Path(source), Path(destination)
    destination.mkdir(parents=True, exist_ok=False)
    data = json.loads((source / "objects.json").read_bytes())
    if data["format"] != "riverhog-minimal-core-frozen-input/v1":
        raise ValueError("unknown frozen fixture format")
    for relative, value in data["metadata_utf8"].items():
        path = destination.joinpath(*safe_name(relative))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(value.encode())
    for relative, recipe in data["payload_recipes"].items():
        if recipe["algorithm"] != "shake256":
            raise ValueError("unknown synthetic payload recipe")
        raw = hashlib.shake_256(recipe["seed"].encode("ascii")).digest(recipe["bytes"])
        if hashlib.sha256(raw).hexdigest() != recipe["sha256"]:
            raise ValueError("synthetic payload recipe differs from frozen identity")
        path = destination.joinpath(*safe_name(relative))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
    for name in ("source_spec.json", "inventory.jsonl", "setup-evidence.json"):
        (destination / name).write_bytes((source / name).read_bytes())
    spec = json.loads((destination / "source_spec.json").read_bytes())
    inventory = (destination / "inventory.jsonl").read_bytes()
    if hashlib.sha256(inventory).hexdigest() != spec["inventory_sha256"]:
        raise ValueError("frozen inventory changed")
    count = 0
    for line in inventory.splitlines():
        row = json.loads(line)
        path = destination.joinpath(*safe_name(row["source"]))
        raw = path.read_bytes()
        if len(raw) != row["bytes"] or hashlib.sha256(raw).hexdigest() != row["sha256"]:
            raise ValueError("restored object differs from its original measured identity")
        count += 1
    return {"objects": count, "inventory_sha256": spec["inventory_sha256"], "all_exact": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("freeze", "restore"))
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.operation == "freeze":
        freeze(args.source, args.destination)
    else:
        print(json.dumps(restore(args.source, args.destination), sort_keys=True))


if __name__ == "__main__":
    main()
