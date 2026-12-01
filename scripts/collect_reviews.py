import _path  # noqa: F401
import argparse
import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from common import config

GAMES = ["com.supercell.clashofclans", "com.supercell.brawlstars", "com.mojang.minecraftpe",
         "com.roblox.client", "com.pubg.krmobile", "com.tencent.ig",
         "com.activision.callofduty.shooter", "com.kiloo.subwaysurf", "com.imangi.templerun2"]
write_lock = threading.Lock()


def collect(app_id: str, per_game: int, out, scraper) -> int:
    reviews, sort = scraper
    title = app_id
    try:
        title = scraper_app(app_id, lang="en", country="us")["title"]
    except Exception:
        pass
    token, total = None, 0
    while total < per_game:
        try:
            batch, token = reviews(app_id, lang="en", country="us", sort=sort.NEWEST, count=200,
                                   continuation_token=token)
        except Exception as exc:
            print(f"[{title}] stopped: {exc}")
            break
        if not batch:
            break
        lines = [json.dumps({"reviewId": r["reviewId"], "game_name": title, "stars": r["score"],
                             "content": r["content"] or "", "date": r["at"].isoformat(),
                             "thumbs_up": r.get("thumbsUpCount", 0)}) + "\n" for r in batch]
        with write_lock:
            out.writelines(lines)
        total += len(batch)
        print(f"[{title}] {total} reviews")
        if token is None:
            break
    return total


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--per-game", type=int, default=20000)
    parser.add_argument("--out", default=os.path.join(config.DATA_DIR, "reviews.jsonl"))
    args = parser.parse_args()
    try:
        from google_play_scraper import Sort, app as scraper_app, reviews
    except ImportError:
        sys.exit("install the scraper first:  pip install google-play-scraper")
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as out, ThreadPoolExecutor(max_workers=len(GAMES)) as pool:
        counts = list(pool.map(lambda a: collect(a, args.per_game, out, (reviews, Sort)), GAMES))
    print(f"done: {sum(counts)} reviews written to {args.out}")
