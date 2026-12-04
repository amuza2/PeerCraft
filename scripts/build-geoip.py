#!/usr/bin/env python3
# Usage: python3 scripts/build-geoip.py dbip-country-lite-YYYY-MM.csv.gz assets/geoip/geoip.bin
"""Converts a DB-IP Country Lite CSV (.csv or .csv.gz) into PeerCraft's PCGEOIP1 geoip.bin."""

from __future__ import annotations

import argparse
import csv
import gzip
import ipaddress
import os
from pathlib import Path
import struct
import sys

MAGIC = b"PCGEOIP1"


def open_csv_text(path: Path):
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def normalize_iso2(raw: str) -> bytes | None:
    code = raw.strip().upper()
    if len(code) != 2 or code == "ZZ" or not code.isascii() or not code.isalpha():
        return None
    return code.encode("ascii")


def sort_and_merge(ranges: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
    if not ranges:
        return []
    ranges.sort(key=lambda r: (r[0], r[1]))
    merged: list[tuple[int, int, bytes]] = []
    for start, end, iso2 in ranges:
        if not merged:
            merged.append((start, end, iso2))
            continue
        prev_start, prev_end, prev_iso2 = merged[-1]
        if iso2 == prev_iso2 and start <= prev_end + 1:
            if end > prev_end:
                merged[-1] = (prev_start, end, prev_iso2)
        elif start <= prev_end:
            # Trim overlap so records stay strictly disjoint and ascending for binary search.
            trimmed_start = prev_end + 1
            if trimmed_start <= end:
                merged.append((trimmed_start, end, iso2))
        else:
            merged.append((start, end, iso2))
    return merged


def parse_dbip_csv(
    csv_path: Path,
) -> tuple[list[tuple[int, int, bytes]], list[tuple[int, int, bytes]]]:
    v4_ranges: list[tuple[int, int, bytes]] = []
    v6_ranges: list[tuple[int, int, bytes]] = []

    with open_csv_text(csv_path) as fh:
        reader = csv.reader(fh)
        for row in reader:
            if len(row) < 3:
                continue
            iso2 = normalize_iso2(row[2])
            if iso2 is None:
                continue
            try:
                start_ip = ipaddress.ip_address(row[0].strip())
                end_ip = ipaddress.ip_address(row[1].strip())
            except ValueError:
                continue

            if isinstance(start_ip, ipaddress.IPv6Address) and start_ip.ipv4_mapped is not None:
                start_ip = start_ip.ipv4_mapped
            if isinstance(end_ip, ipaddress.IPv6Address) and end_ip.ipv4_mapped is not None:
                end_ip = end_ip.ipv4_mapped

            if start_ip.version != end_ip.version:
                continue
            start_int = int(start_ip)
            end_int = int(end_ip)
            if start_int > end_int:
                continue

            if start_ip.version == 4:
                v4_ranges.append((start_int, end_int, iso2))
            else:
                v6_ranges.append((start_int, end_int, iso2))

    return sort_and_merge(v4_ranges), sort_and_merge(v6_ranges)


def write_pcgeoip1(
    output_path: Path,
    v4_ranges: list[tuple[int, int, bytes]],
    v6_ranges: list[tuple[int, int, bytes]],
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    with tmp_path.open("wb") as out:
        out.write(struct.pack("<8sII", MAGIC, len(v4_ranges), len(v6_ranges)))
        pack_v4 = struct.Struct("<II2s").pack
        for start, end, iso2 in v4_ranges:
            out.write(pack_v4(start, end, iso2))
        for start, end, iso2 in v6_ranges:
            out.write(start.to_bytes(16, "little"))
            out.write(end.to_bytes(16, "little"))
            out.write(iso2)
    os.replace(tmp_path, output_path)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description="Convert a DB-IP Country Lite CSV (.csv or .csv.gz) into PeerCraft PCGEOIP1 geoip.bin."
    )
    parser.add_argument("input_csv", type=Path, help="Path to dbip-country-lite-*.csv or .csv.gz")
    parser.add_argument(
        "output_bin",
        type=Path,
        nargs="?",
        default=Path("assets/geoip/geoip.bin"),
        help="Output path for geoip.bin (default: assets/geoip/geoip.bin)",
    )
    args = parser.parse_args(argv)

    if not args.input_csv.is_file():
        print(f"error: input file not found: {args.input_csv}", file=sys.stderr)
        return 1

    v4_ranges, v6_ranges = parse_dbip_csv(args.input_csv)
    write_pcgeoip1(args.output_bin, v4_ranges, v6_ranges)
    size_bytes = args.output_bin.stat().st_size
    print(
        f"Wrote {args.output_bin} ({size_bytes:,} bytes): "
        f"{len(v4_ranges):,} IPv4 ranges, {len(v6_ranges):,} IPv6 ranges."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
