"""
Collect ~300 English productivity YouTube channels averaging 80k+ views,
filling quotas per view band and per sub-niche so the sample isn't lopsided.

Usage:   python collect_channels.py [max_searches]     (default 40)
Resumable: every screened channel (accepted or rejected) is stored in
screening_log, so re-running never re-checks a channel. If the daily API
quota runs out it stops cleanly; run it again tomorrow.

Needs:   pip install requests langdetect
         export YOUTUBE_API_KEY=...   (change KEY_NAME below if yours differs)
"""
import os
import re
import sys
import time
import random
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

import requests
from langdetect import detect, DetectorFactory
from langdetect.lang_detect_exception import LangDetectException

DetectorFactory.seed = 0  # make language detection deterministic

KEY_NAME = "YT_DATA_API"
DB = "Channel.db"
BASE = "https://www.googleapis.com/youtube/v3"

# ---- sampling rules ---------------------------------------------------------
TARGET = 300
MIN_AVG = 80_000
# (label, lower bound, upper bound, share of TARGET)
BANDS = [
    ("80-120k", 80_000, 120_000, 0.50),
    ("120-200k", 120_000, 200_000, 0.30),
    ("200k+", 200_000, float("inf"), 0.20),
]
BAND_MAX = {label: round(TARGET * share) for label, _, _, share in BANDS}
NICHE_MAX = round(TARGET * 0.20)  # no sub-niche may exceed 20% of the sample

N_VIDEOS = 20          # videos averaged per channel
MIN_VIDEOS = 10        # need at least this many eligible videos
MIN_LONG_SEC = 180     # drops Shorts
MIN_AGE_DAYS = 14      # views are still climbing before this
MAX_INACTIVE_DAYS = 180
MIN_ENGLISH_SHARE = 0.8

# Sub-niche -> discovery queries. A channel is tagged with the niche of the
# query that first found it (approximate, but good enough for balancing).
NICHES = {
    "note-taking": ["notion setup", "obsidian workflow", "second brain",
                    "note taking system", "apple notes tips"],
    "study": ["study tips", "how to study effectively", "productive study routine",
              "student productivity", "exam revision methods"],
    "habits": ["building habits", "morning routine productivity",
               "atomic habits", "habit tracker", "self improvement system"],
    "time-management": ["time management", "weekly planning system",
                        "to do list method", "time blocking", "prioritisation"],
    "tech-tools": ["productivity apps", "ai tools for productivity",
                   "mac productivity", "iphone productivity", "desk setup productivity"],
    "work-focus": ["deep work", "how to focus", "remote work routine",
                   "work from home productivity", "avoid procrastination"],
}


# ---- API plumbing -----------------------------------------------------------
class QuotaExceeded(Exception):
    pass


class ApiError(Exception):
    def __init__(self, status, reason):
        super().__init__(f"{status} {reason}")
        self.status = status
        self.reason = reason


def api(endpoint, **params):
    params["key"] = os.environ[KEY_NAME]
    for attempt in range(3):
        r = requests.get(f"{BASE}/{endpoint}", params=params, timeout=30)
        if r.status_code == 200:
            return r.json()
        try:
            errors = r.json().get("error", {}).get("errors", [])
            reason = errors[0].get("reason", "") if errors else ""
        except ValueError:
            reason = ""
        if reason in ("quotaExceeded", "dailyLimitExceeded"):
            raise QuotaExceeded()
        if r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        raise ApiError(r.status_code, reason)
    raise ApiError(r.status_code, "server_error")


def parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def parse_duration(s):
    """Seconds from an ISO 8601 duration; 0 if missing (live/upcoming videos)."""
    m = re.fullmatch(r"P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", s or "")
    if not m:
        return 0
    d, h, mi, sec = (int(x or 0) for x in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + sec


def chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


# ---- discovery --------------------------------------------------------------
def discover(query, now):
    """Search a random 60-day window so repeat queries surface different channels."""
    end = now - timedelta(days=random.randint(14, 700))
    start = end - timedelta(days=60)
    data = api(
        "search", part="snippet", q=query, type="video", maxResults=50,
        relevanceLanguage="en", order="date",
        videoDuration=random.choice(["medium", "medium", "medium", "long"]),
        publishedAfter=start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        publishedBefore=end.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    ids = []
    for item in data.get("items", []):
        cid = item["snippet"]["channelId"]
        if cid not in ids:
            ids.append(cid)
    return ids


# ---- measuring and screening ------------------------------------------------
def fetch_videos(channel):
    uploads = channel["contentDetails"]["relatedPlaylists"]["uploads"]
    try:
        pl = api("playlistItems", part="contentDetails", playlistId=uploads, maxResults=50)
    except ApiError as e:
        if e.status in (403, 404):
            return []
        raise
    ids = [i["contentDetails"]["videoId"] for i in pl.get("items", [])]
    if not ids:
        return []
    return api("videos", part="snippet,contentDetails,statistics", id=",".join(ids)).get("items", [])


def is_english(titles):
    hits = total = 0
    for t in titles:
        try:
            total += 1
            hits += detect(t) == "en"
        except LangDetectException:
            total -= 1
    return total > 0 and hits / total >= MIN_ENGLISH_SHARE


def screen(channel, vids, now):
    """Return (reason, stats). reason == 'ok' means it passes the hard rules."""
    if channel["snippet"]["title"].endswith("- Topic"):
        return "topic_channel", None
    if not vids:
        return "no_videos", None
    published = lambda v: parse_iso(v["snippet"]["publishedAt"])
    vids.sort(key=published, reverse=True)
    if now - published(vids[0]) > timedelta(days=MAX_INACTIVE_DAYS):
        return "inactive", None
    eligible = [
        v for v in vids
        if parse_duration(v.get("contentDetails", {}).get("duration")) > MIN_LONG_SEC
        and now - published(v) >= timedelta(days=MIN_AGE_DAYS)
        and "viewCount" in v.get("statistics", {})
    ][:N_VIDEOS]
    if len(eligible) < MIN_VIDEOS:
        return "too_few_videos", None
    views = [int(v["statistics"]["viewCount"]) for v in eligible]
    stats = {"avg": statistics.mean(views), "median": statistics.median(views),
             "videos": eligible}
    if not is_english([v["snippet"]["title"] for v in eligible]):
        return "not_english", stats
    if stats["avg"] < MIN_AVG:
        return "below_80k", stats
    return "ok", stats


def band_of(avg):
    for label, lo, hi, _ in BANDS:
        if lo <= avg < hi:
            return label


# ---- database ---------------------------------------------------------------
def log(conn, cid, passed, reason, stats=None, niche=None, band=None):
    conn.execute(
        """INSERT INTO screening_log
           (channel_id, passed, reason, avg_views, median_views, niche, band)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (cid, passed, reason,
         stats["avg"] if stats else None,
         stats["median"] if stats else None, niche, band),
    )


def save_accepted(conn, channel, stats, niche, band, fetched_at):
    cid = channel["id"]
    subs = channel["statistics"].get("subscriberCount")  # absent if hidden
    conn.execute(
        "INSERT OR IGNORE INTO channels (channel_id, link, title, subscribers) VALUES (?, ?, ?, ?)",
        (cid, f"https://www.youtube.com/channel/{cid}", channel["snippet"]["title"],
         int(subs) if subs else None),
    )
    for v in stats["videos"]:
        st = v["statistics"]
        conn.execute(
            "INSERT OR IGNORE INTO videos (video_id, channel_id, title, published_at, duration_sec) VALUES (?, ?, ?, ?, ?)",
            (v["id"], cid, v["snippet"]["title"], v["snippet"]["publishedAt"],
             parse_duration(v["contentDetails"]["duration"])),
        )
        conn.execute(
            "INSERT OR IGNORE INTO video_snapshots (video_id, fetched_at, views, likes, comments) VALUES (?, ?, ?, ?, ?)",
            (v["id"], fetched_at, int(st["viewCount"]),
             int(st["likeCount"]) if "likeCount" in st else None,
             int(st["commentCount"]) if "commentCount" in st else None),
        )
    log(conn, cid, 1, "accepted", stats, niche, band)


def load_counts(conn):
    bands = {label: 0 for label, *_ in BANDS}
    niches = {n: 0 for n in NICHES}
    for band, niche, n in conn.execute(
        "SELECT band, niche, COUNT(*) FROM screening_log WHERE passed = 1 GROUP BY band, niche"
    ):
        bands[band] = bands.get(band, 0) + n
        niches[niche] = niches.get(niche, 0) + n
    return bands, niches


# ---- main loop --------------------------------------------------------------
def main():
    if KEY_NAME not in os.environ:
        sys.exit(f"Set {KEY_NAME} first (export {KEY_NAME}=...)")
    max_searches = int(sys.argv[1]) if len(sys.argv) > 1 else 40

    conn = sqlite3.connect(DB)
    conn.execute("PRAGMA foreign_keys = ON")
    seen = {r[0] for r in conn.execute("SELECT channel_id FROM screening_log")}
    band_n, niche_n = load_counts(conn)

    try:
        for _ in range(max_searches):
            total = sum(band_n.values())
            if total >= TARGET:
                break
            open_niches = [n for n in NICHES if niche_n[n] < NICHE_MAX]
            if not open_niches:
                break
            niche = random.choice(open_niches)
            query = random.choice(NICHES[niche])
            now = datetime.now(timezone.utc)
            new_ids = [i for i in discover(query, now) if i not in seen]
            print(f"[{total}/{TARGET}] '{query}' -> {len(new_ids)} new channels")

            for batch in chunks(new_ids, 50):
                items = api("channels", part="snippet,statistics,contentDetails",
                            id=",".join(batch)).get("items", [])
                for ch in items:
                    cid = ch["id"]
                    seen.add(cid)
                    try:
                        reason, stats = screen(ch, fetch_videos(ch), now)
                    except ApiError as e:
                        print(f"  ! skipped {ch['snippet']['title']}: {e}")
                        seen.discard(cid)
                        continue
                    if reason != "ok":
                        log(conn, cid, 0, reason, stats, niche)
                    else:
                        band = band_of(stats["avg"])
                        if band_n[band] >= BAND_MAX[band]:
                            log(conn, cid, 0, "band_full", stats, niche, band)
                        elif niche_n[niche] >= NICHE_MAX:
                            log(conn, cid, 0, "niche_full", stats, niche, band)
                        else:
                            save_accepted(conn, ch, stats, niche, band,
                                          now.strftime("%Y-%m-%dT%H:%M:%SZ"))
                            band_n[band] += 1
                            niche_n[niche] += 1
                            print(f"  + {ch['snippet']['title']} ({band}, avg {stats['avg']:,.0f})")
                    conn.commit()
    except QuotaExceeded:
        print("Daily API quota used up. Progress is saved; run again tomorrow.")
    finally:
        conn.commit()
        conn.close()

    print("Bands:", band_n, "of", BAND_MAX)
    print("Niches:", niche_n, "cap", NICHE_MAX)


if __name__ == "__main__":
    main()
