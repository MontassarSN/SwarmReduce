import _path  
import argparse
import json
import os
import random
from datetime import datetime, timedelta

from common import config

GAMES = ["Clash of Clans", "Brawl Stars", "Minecraft", "Roblox", "PUBG Mobile", "Call of Duty Mobile",
         "Subway Surfers", "Temple Run 2", "Candy Crush", "Among Us"]
POSITIVE = ["amazing game", "so much fun", "love it", "best game ever", "great graphics and smooth gameplay",
            "addictive and relaxing", "perfect for playing with friends", "awesome update", "really enjoyable"]
NEGATIVE = ["too many ads", "game keeps crashing", "terrible matchmaking", "pay to win", "laggy and unfair",
            "lost all my progress after the update", "support never answers", "waste of time", "servers are down"]
NEUTRAL = ["its okay", "average game", "fine for killing time", "not bad but repetitive", "good idea poor execution"]


def review_text(stars: int, rng: random.Random) -> str:
    pool = POSITIVE if stars >= 4 else NEGATIVE if stars <= 2 else NEUTRAL
    return ", ".join(rng.sample(pool, k=min(len(pool), rng.randint(1, 3))))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=200_000)
    parser.add_argument("--out", default=os.path.join(config.DATA_DIR, "reviews.jsonl"))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    rng = random.Random(args.seed)
    start = datetime(2026, 1, 1)
    bias = {g: rng.uniform(2.6, 4.6) for g in GAMES}          # each game has its own average quality
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        for i in range(args.n):
            game = rng.choice(GAMES)
            stars = max(1, min(5, round(rng.gauss(bias[game], 1.2))))
            when = start + timedelta(days=rng.randrange(90), hours=min(23, int(rng.triangular(0, 24, 20))),
                                     minutes=rng.randrange(60))
            f.write(json.dumps({"reviewId": f"r{i}", "game_name": game, "stars": stars,
                                "content": review_text(stars, rng), "date": when.isoformat(),
                                "thumbs_up": rng.randrange(50)}) + "\n")
    print(f"wrote {args.n} reviews to {args.out} ({os.path.getsize(args.out) / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
