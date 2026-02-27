#!/usr/bin/env python3
"""
Generate compact_range URLs for shards in tici.tici_shard_meta that satisfy:
1) shard_size < MAX_SIZE
2) at least one fragment has p < MIN_P
"""

import argparse
import json
import math

import pymysql


def rust_round(x: float) -> int:
    if x >= 0:
        return int(math.floor(x + 0.5))
    return int(math.ceil(x - 0.5))


def bytes_to_hex(v) -> str:
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, memoryview):
        return v.tobytes().hex()
    raise TypeError(f"unexpected key type: {type(v)}")


def parse_manifest(manifest_json: str, min_p: float, strict: bool = False):
    manifest = json.loads(manifest_json)
    fragments = manifest.get("fragments", [])
    total_size = 0
    has_low_p = False

    for idx, frag in enumerate(fragments):
        p = float(frag.get("p", 1.0))
        if p < 0:
            if strict:
                raise ValueError(f"fragment[{idx}] has negative p={p}")
            continue

        if p < min_p:
            has_low_p = True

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

        total_size += rust_round(float(size) * p)

    return total_size, has_low_p


def build_urls(base_url: str, table_id: int, index_id: int, start_hex: str, end_hex: str):
    common = (
        f"{base_url}/op/meta/compact_range"
        f"?table_id={table_id}&index_id={index_id}"
        f"&start_key={start_hex}&end_key={end_hex}"
    )
    return f"{common}&level=0", f"{common}&level=1"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate compact_range URLs for eligible shards."
    )
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=3306)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", default="")
    parser.add_argument("--database", default="tici")
    parser.add_argument("--table", default="tici_shard_meta")
    parser.add_argument("--max-size", type=int, required=True)
    parser.add_argument("--min-p", type=float, required=True)
    parser.add_argument(
        "--where",
        default="",
        help="Optional SQL WHERE condition, e.g. 'table_id=123 and index_id=456'",
    )
    parser.add_argument(
        "--base-url",
        default="127.0.0.1:8501",
        help="Base host:port for compact_range URL output",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Fail on malformed manifest fields instead of skipping malformed fragments.",
    )
    args = parser.parse_args()

    conn = pymysql.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.Cursor,
    )

    sql = (
        f"SELECT shard_id, table_id, index_id, start_key, end_key, manifest "
        f"FROM {args.table}"
    )
    if args.where.strip():
        sql += f" WHERE {args.where}"

    matched = 0
    malformed = 0
    level0_cmds = []
    level1_cmds = []

    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            for shard_id, table_id, index_id, start_key, end_key, manifest in cur.fetchall():
                try:
                    size, has_low_p = parse_manifest(
                        manifest, min_p=args.min_p, strict=args.strict
                    )
                except Exception as exc:
                    malformed += 1
                    print(f"shard_id={shard_id} malformed manifest: {exc}")
                    if args.strict:
                        raise ValueError(f"shard_id={shard_id} malformed manifest: {exc}") from exc
                    continue

                if size >= args.max_size or not has_low_p:
                    continue

                start_hex = bytes_to_hex(start_key)
                end_hex = bytes_to_hex(end_key)
                url0, url1 = build_urls(
                    args.base_url, table_id, index_id, start_hex, end_hex
                )
                level0_cmds.append(f"curl '{url0}'")
                level1_cmds.append(f"curl '{url1}'")
                matched += 1

        for cmd in level0_cmds:
            print(cmd)
        for cmd in level1_cmds:
            print(cmd)

        print(f"# matched_shards={matched}, malformed_rows={malformed}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

