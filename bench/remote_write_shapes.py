"""Writes remote write bodies in the shapes vmagent sends, for bench/remote_write_columns.exs.

    python3 bench/remote_write_shapes.py <folder> <path of libsnappy>
"""

import ctypes
import os
import random
import struct
import sys

SERIES_IN_BODY = 10_000
FIRST_TIMESTAMP_MS = 1_767_225_600_000
SCRAPE_INTERVAL_MS = 15_000
TARGET_OFFSET_MS = 137

folder = sys.argv[1]
libsnappy = ctypes.CDLL(sys.argv[2])
libsnappy.snappy_max_compressed_length.restype = ctypes.c_size_t


def compress(protobuf):
    capacity = libsnappy.snappy_max_compressed_length(ctypes.c_size_t(len(protobuf)))
    compressed = ctypes.create_string_buffer(capacity)
    length = ctypes.c_size_t(capacity)
    status = libsnappy.snappy_compress(
        protobuf, ctypes.c_size_t(len(protobuf)), compressed, ctypes.byref(length)
    )
    assert status == 0
    return compressed.raw[: length.value]


def varint(value):
    encoded = b""
    while value > 127:
        encoded += bytes([value & 127 | 128])
        value >>= 7
    return encoded + bytes([value])


def message(field, content):
    return varint(field << 3 | 2) + varint(len(content)) + content


def labels(target, index):
    subsystem = random.choice(["cpu", "memory", "network", "fs"])
    measure = random.choice(["usage", "receive", "limit"])
    pairs = [
        ("__name__", f"container_{subsystem}_{measure}_{index % 211}_total"),
        ("container", random.choice(["api", "proxy", "worker", "sidecar"])),
        ("cpu", f"cpu{index % 16:02}"),
        ("id", f"/kubepods/burstable/pod{index * 2654435761 % 2**32:08x}"),
        ("image", f"registry.local/team/app-{target % 17}:v1.{target % 9}"),
        ("namespace", f"ns-{target % 23}"),
        ("pod", f"app-{target % 17}-{target * 40503 % 65536:04x}-{index % 997}"),
        ("interface", f"eth{index % 4}"),
        ("instance", f"10.0.{target // 256}.{target % 256}:10250"),
        ("job", "kubelet"),
    ]
    return b"".join(
        message(1, message(1, name.encode()) + message(2, value.encode())) for name, value in pairs
    )


def sample(timestamp_ms):
    value = random.choice([round(random.uniform(0, 1e6)), random.uniform(0, 1), 0])
    return message(2, b"\x09" + struct.pack("<d", value) + b"\x10" + varint(timestamp_ms))


def write(shape, number, series):
    protobuf = b"".join(message(1, one) for one in series)
    compressed = compress(protobuf)
    os.makedirs(f"{folder}/{shape}", exist_ok=True)
    with open(f"{folder}/{shape}/{number:04}.bin", "wb") as body:
        body.write(compressed)
    if number == 0:
        print(f"{shape}: {len(protobuf)} bytes, {len(compressed)} compressed")


random.seed(7)
scraped = [labels(index // 1000, index) for index in range(SERIES_IN_BODY)]

for number in range(20):
    scraped_at = FIRST_TIMESTAMP_MS + number * SCRAPE_INTERVAL_MS
    write(
        "one_scrape",
        number,
        [
            run + sample(scraped_at + index // 1000 * TARGET_OFFSET_MS)
            for index, run in enumerate(scraped)
        ],
    )

for number in range(20):
    write(
        "many_samples",
        number,
        [
            run
            + b"".join(
                sample(FIRST_TIMESTAMP_MS + (number * 100 + step) * SCRAPE_INTERVAL_MS)
                for step in range(100)
            )
            for run in scraped[number * 100 : number * 100 + 100]
        ],
    )

for number in range(20):
    scraped_at = FIRST_TIMESTAMP_MS + number * SCRAPE_INTERVAL_MS
    targets = list(range(200))
    random.shuffle(targets)
    write(
        "shuffled_targets",
        number,
        [
            scraped[index] + sample(scraped_at + target * TARGET_OFFSET_MS)
            for target in targets
            for index in range(target * 50, target * 50 + 50)
        ],
    )

for number in range(100):
    first = number * SERIES_IN_BODY
    write(
        "million_series",
        number,
        [
            labels(1000 + index // 1000, index)
            + sample(FIRST_TIMESTAMP_MS + (index - first) // 1000 * TARGET_OFFSET_MS)
            for index in range(first, first + SERIES_IN_BODY)
        ],
    )
