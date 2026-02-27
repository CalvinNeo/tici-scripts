#!/usr/bin/env python3
"""
Compute shard size statistics from tici_shard_meta.manifest.

Size formula follows Rust logic in ShardManifest::get_total_estimated_bytes:
    sum(round(frag.property.size * frag.p))
"""

import argparse
import json
import math
from statistics import mean

import pymysql


def rust_round(x: float) -> int:
    """
    Rust f64::round semantics: half-way cases round away from zero.
    """
    if x >= 0:
        return int(math.floor(x + 0.5))
    return int(math.ceil(x - 0.5))


def percentile(values, p: float) -> float:
    """
    Linear interpolation percentile in [0, 100], like numpy default.
    """
    if not values:
        raise ValueError("empty input")
    if len(values) == 1:
        return float(values[0])

    vals = sorted(values)
    rank = (len(vals) - 1) * (p / 100.0)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    if lo == hi:
        return float(vals[lo])
    frac = rank - lo
    return vals[lo] * (1.0 - frac) + vals[hi] * frac


def percentile_with_shard_ids(shards, p: float):
    """
    Return percentile value together with shard id(s) at percentile rank.
    For interpolated ranks, return both boundary shard ids.
    """
    if not shards:
        raise ValueError("empty input")
    if len(shards) == 1:
        shard_id, size = shards[0]
        return float(size), shard_id, shard_id

    ordered = sorted(shards, key=lambda x: x[1])  # (shard_id, size), asc by size
    rank = (len(ordered) - 1) * (p / 100.0)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    lo_id, lo_size = ordered[lo]
    hi_id, hi_size = ordered[hi]
    if lo == hi:
        return float(lo_size), lo_id, lo_id
    frac = rank - lo
    value = lo_size * (1.0 - frac) + hi_size * frac
    return value, lo_id, hi_id


def shard_size_from_manifest_json(manifest_json: str, strict: bool = False) -> int:
    manifest = json.loads(manifest_json)
    fragments = manifest.get("fragments", [])
    total = 0
    for idx, frag in enumerate(fragments):
        p = frag.get("p", 1.0)
        prop = frag.get("f", {}).get("property")
        if prop is None:
            if strict:
                raise ValueError(f"fragment[{idx}] missing f.property")
            continue
        size = prop.get("size")
        if size is None:
            if strict:
                raise ValueError(f"fragment[{idx}] missing f.property.size")
            continue
        total += rust_round(float(size) * float(p))
    return total


def format_bytes(n: float) -> str:
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    v = float(n)
    for u in units:
        if abs(v) < 1024.0 or u == units[-1]:
            return f"{v:.2f} {u}"
        v /= 1024.0
    return f"{n:.2f} B"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Parse tici_shard_meta.manifest and print shard size stats."
    )
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=3306)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password")
    parser.add_argument("--database", default="tici")
    parser.add_argument("--table", default="tici_shard_meta")
    parser.add_argument(
        "--where",
        default="",
        help="Optional SQL WHERE condition, e.g. 'table_id=123 and index_id=456'",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Fail on malformed manifest/fragment fields instead of skipping.",
    )
    args = parser.parse_args()

    conn = pymysql.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        database=args.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.Cursor,
    )
    try:
        sql = f"SELECT shard_id, manifest FROM {args.table}"
        if args.where.strip():
            sql += f" WHERE {args.where}"

        shard_sizes = []
        bad_rows = []
        with conn.cursor() as cur:
            cur.execute(sql)
            for shard_id, manifest in cur.fetchall():
                try:
                    size = shard_size_from_manifest_json(manifest, strict=args.strict)
                    shard_sizes.append((shard_id, size))
                except Exception as exc:
                    bad_rows.append((shard_id, str(exc)))

        if not shard_sizes:
            print("No valid shard sizes found.")
            if bad_rows:
                print(f"Malformed rows: {len(bad_rows)}")
            return

        sizes = [size for _, size in shard_sizes]
        print(f"Total shards analyzed: {len(shard_sizes)}")
        print(f"Malformed rows skipped: {len(bad_rows)}")
        print(f"avg  : {mean(sizes):.2f} bytes ({format_bytes(mean(sizes))})")

        for p in (10, 25, 50, 75, 90, 99, 99.9, 100):
            val, lo_id, hi_id = percentile_with_shard_ids(shard_sizes, p)
            if lo_id == hi_id:
                shard_hint = f"shard_id={lo_id}"
            else:
                shard_hint = f"shard_id between [{lo_id}, {hi_id}]"
            print(f"p{p:<5}: {val:.2f} bytes ({format_bytes(val)}), {shard_hint}")

        if bad_rows:
            print("\nFirst 20 malformed rows:")
            for shard_id, err in bad_rows[:20]:
                print(f"  shard_id={shard_id}: {err}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

