"""Shared test helpers."""
import json
import os
import random
import socket
import tempfile


def free_port(udp: bool = False) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def make_reviews(directory: str, n: int = 3000, name: str = "reviews.jsonl", seed: int = 1) -> str:
    """Small deterministic reviews file (plus a few corrupt lines that must be skipped)."""
    rng = random.Random(seed)
    games = ["Alpha", "Beta", "Gamma"]
    words = ["great", "awful", "laggy", "fun", "crash", "ads", "love", "broken"]
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as f:
        for i in range(n):
            f.write(json.dumps({"game_name": rng.choice(games), "stars": rng.randint(1, 5),
                                "content": " ".join(rng.choices(words, k=4)),
                                "date": f"2026-03-{rng.randint(1, 28):02d}T{rng.randint(0, 23):02d}:00:00"}) + "\n")
            if i % 500 == 0:
                f.write("{not json\n\n")
    return path


def tmpdir() -> tempfile.TemporaryDirectory:
    return tempfile.TemporaryDirectory()
