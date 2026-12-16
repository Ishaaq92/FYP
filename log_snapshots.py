"""
Log views / likes / comments for every tracked video, plus daily channel stats.

Usage:
    python log_snapshots.py             # full run
    python log_snapshots.py --dry-run   # no API calls: shows what would be fetched
    python log_snapshots.py --limit 3   # only the first 3 channels (cheap first test)

What it does each run:
  1. Finds new uploads for each channel (uploads playlist, 1 API unit per channel)
     and adds long-form ones to `videos`. Shorts are remembered in `ignored_videos`
     so they're never re-fetched.
  2. Snapshots every video that is due: daily for the first 30 days of a video's
     life, weekly up to 180 days, then it stops.
  3. Snapshots channel stats (subscribers, total views) once a day.

Safe to re-run: a video or channel snapshotted in the last ~20 hours is skipped,
and progress is committed batch by batch, so a quota stop loses nothing.
Typical cost: ~350 API units a day for 300 channels (no `search` calls).
"""
import argparse
import math
import sqlite3
from datetime import datetime, timedelta, timezone

from collect_channels import (
    DB, MIN_LONG_SEC, ApiError, NetworkDown, QuotaExceeded,
    api, chunks, parse_duration, parse_iso,
)

FMT = "%Y-%m-%dT%H:%M:%SZ"
NEW_UPLOADS_PER_CHANNEL = 10   # recent uploads checked per channel per run
DAILY_UNTIL_DAYS = 30          # snapshot daily while a video is this young...
WEEKLY_UNTIL_DAYS = 180        # ...then weekly until this age, then stop
DAILY_GAP_H = 20               # "daily" = at least this many hours since last
WEEKLY_GAP_D = 6.5


def ensure_tables(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ignored_videos (
            video_id TEXT PRIMARY KEY,
            reason   TEXT
        )""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS channel_snapshots (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id   TEXT NOT NULL REFERENCES channels(channel_id),
            fetched_at   TEXT NOT NULL,
            subscribers  INTEGER,
            total_views  INTEGER,
            video_count  INTEGER,
            UNIQUE (channel_id, fetched_at)
        )""")
    conn.commit()


# ---- 1. new uploads ---------------------------------------------------------
def discover_new_videos(conn, channels):
    known = {r[0] for r in conn.execute("SELECT video_id FROM videos")}
    known |= {r[0] for r in conn.execute("SELECT video_id FROM ignored_videos")}

    new = {}  # video_id -> channel_id
    for cid in channels:
        try:
            # a channel's uploads playlist id is its channel id with UC -> UU
            data = api("playlistItems", part="contentDetails",
                       playlistId="UU" + cid[2:],
                       maxResults=NEW_UPLOADS_PER_CHANNEL)
        except ApiError as e:
            print(f"  ! {cid}: uploads playlist unavailable ({e})")
            continue
        for item in data.get("items", []):
            vid = item["contentDetails"]["videoId"]
            if vid not in known:
                new[vid] = cid

    added = 0
    for batch in chunks(list(new), 50):
        items = api("videos", part="snippet,contentDetails",
                    id=",".join(batch)).get("items", [])
        for v in items:
            dur = parse_duration(v["contentDetails"].get("duration"))
            if dur == 0:
                continue  # live / premiere with no duration yet: retry next run
            if dur <= MIN_LONG_SEC:
                conn.execute("INSERT OR IGNORE INTO ignored_videos VALUES (?, ?)",
                             (v["id"], "short"))
                continue
            conn.execute(
                """INSERT OR IGNORE INTO videos
                   (video_id, channel_id, title, published_at, duration_sec)
                   VALUES (?, ?, ?, ?, ?)""",
                (v["id"], new[v["id"]], v["snippet"]["title"],
                 v["snippet"]["publishedAt"], dur))
            added += 1
        conn.commit()
    return added


# ---- 2. video snapshots -----------------------------------------------------
def is_due(published_at, last_fetched, now):
    if last_fetched is None:
        return True  # never snapshotted
    age = now - parse_iso(published_at)
    gap = now - parse_iso(last_fetched)
    if age <= timedelta(days=DAILY_UNTIL_DAYS):
        return gap >= timedelta(hours=DAILY_GAP_H)
    if age <= timedelta(days=WEEKLY_UNTIL_DAYS):
        return gap >= timedelta(days=WEEKLY_GAP_D)
    return False


def due_videos(conn, channels, now):
    allowed = set(channels)
    rows = conn.execute("""
        SELECT v.video_id, v.channel_id, v.published_at, MAX(s.fetched_at)
        FROM videos v
        LEFT JOIN video_snapshots s ON s.video_id = v.video_id
        GROUP BY v.video_id""").fetchall()
    return [vid for vid, cid, pub, last in rows
            if cid in allowed and is_due(pub, last, now)]


def snapshot_videos(conn, video_ids, fetched_at):
    saved = missing = 0
    for batch in chunks(video_ids, 50):
        items = api("videos", part="statistics", id=",".join(batch)).get("items", [])
        returned = set()
        for v in items:
            st = v.get("statistics", {})
            returned.add(v["id"])
            conn.execute(
                """INSERT OR IGNORE INTO video_snapshots
                   (video_id, fetched_at, views, likes, comments)
                   VALUES (?, ?, ?, ?, ?)""",
                (v["id"], fetched_at,
                 int(st["viewCount"]) if "viewCount" in st else None,
                 int(st["likeCount"]) if "likeCount" in st else None,      # hidden -> NULL
                 int(st["commentCount"]) if "commentCount" in st else None))  # off -> NULL
            saved += 1
        missing += len(set(batch) - returned)  # deleted / made private
        conn.commit()
    return saved, missing


# ---- 3. channel snapshots ---------------------------------------------------
def snapshot_channels(conn, channels, now, fetched_at):
    cutoff = (now - timedelta(hours=DAILY_GAP_H)).strftime(FMT)
    done = {r[0] for r in conn.execute(
        "SELECT channel_id FROM channel_snapshots WHERE fetched_at >= ?", (cutoff,))}
    todo = [c for c in channels if c not in done]
    saved = 0
    for batch in chunks(todo, 50):
        items = api("channels", part="statistics", id=",".join(batch)).get("items", [])
        for ch in items:
            st = ch.get("statistics", {})
            conn.execute(
                """INSERT OR IGNORE INTO channel_snapshots
                   (channel_id, fetched_at, subscribers, total_views, video_count)
                   VALUES (?, ?, ?, ?, ?)""",
                (ch["id"], fetched_at,
                 int(st["subscriberCount"]) if "subscriberCount" in st else None,
                 int(st["viewCount"]) if "viewCount" in st else None,
                 int(st["videoCount"]) if "videoCount" in st else None))
            saved += 1
        conn.commit()
    return saved


# ---- main -------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true",
                        help="no API calls; show what would be fetched")
    parser.add_argument("--limit", type=int, help="only the first N channels")
    args = parser.parse_args()

    conn = sqlite3.connect(DB)
    conn.execute("PRAGMA foreign_keys = ON")
    ensure_tables(conn)

    channels = [r[0] for r in conn.execute("SELECT channel_id FROM channels ORDER BY channel_id")]
    if args.limit:
        channels = channels[:args.limit]
    now = datetime.now(timezone.utc)
    fetched_at = now.strftime(FMT)

    try:
        if args.dry_run:
            due = due_videos(conn, channels, now)
            units = len(channels) + math.ceil(len(due) / 50) + math.ceil(len(channels) / 50)
            print(f"[dry run] {len(channels)} channels, {len(due)} videos due for a snapshot")
            print(f"[dry run] roughly {units} API units (plus 1 per 50 new uploads)")
            return

        added = discover_new_videos(conn, channels)
        print(f"New long-form videos added: {added}")

        due = due_videos(conn, channels, now)
        saved, missing = snapshot_videos(conn, due, fetched_at)
        print(f"Video snapshots saved: {saved} ({missing} no longer available)")

        n = snapshot_channels(conn, channels, now, fetched_at)
        print(f"Channel snapshots saved: {n}")
    except QuotaExceeded:
        print("Hit the API quota or rate limit. Progress is saved; run again later.")
    except NetworkDown:
        print("Lost the network connection. Progress is saved; run again when you're online.")
    finally:
        conn.commit()
        conn.close()


if __name__ == "__main__":
    main()
