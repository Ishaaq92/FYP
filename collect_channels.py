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
LOOKBACK_DAYS = 180    # discovery only searches recent uploads (channels are active)
WINDOW_DAYS = 7        # width of each random search window
# Free pre-check from channel stats (no extra API calls). Channels whose lifetime
# average views per video is below this are skipped as "low_lifetime_avg".
# Heuristic: a fast-growing channel could be missed. Set to 0 to turn it off.
LIFETIME_AVG_FLOOR = 10_000
TOP_BAND = BANDS[-1][0]
# Once the top band is full, huge channels can only be rejected, so don't spend
# quota measuring them. They're still logged as "skipped_high_subs".
SKIP_SUBS_WHEN_TOP_FULL = 1_500_000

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
                    "note taking system", "apple notes tips", "notion templates",
                    "zettelkasten method", "anki flashcards workflow",
                    "digital planner ipad", "notion ai workflow"],
    "study": ["study tips", "how to study effectively", "productive study routine",
              "student productivity", "exam revision methods", "study with me",
              "active recall", "college productivity", "how to take notes in class",
              "medical school study tips"],
    "habits": ["building habits", "morning routine productivity",
               "atomic habits", "habit tracker", "self improvement system",
               "bullet journal setup", "journaling routine", "dopamine detox",
               "5am morning routine", "self discipline"],
    "time-management": ["time management", "weekly planning system",
                        "to do list method", "time blocking", "prioritisation",
                        "pomodoro technique", "eisenhower matrix",
                        "getting things done GTD", "daily planning routine",
                        "work life balance"],
    "tech-tools": ["productivity apps", "ai tools for productivity",
                   "mac productivity", "iphone productivity", "desk setup productivity",
                   "chatgpt productivity", "excel tips", "ipad productivity setup"],
    "work-focus": ["deep work", "how to focus", "remote work routine",
                   "work from home productivity", "avoid procrastination",
                   "adhd productivity tips", "productive day in my life",
                   "software engineer productivity", "freelance productivity",
                   "focus routine"],
}


# ---- API plumbing -----------------------------------------------------------
class QuotaExceeded(Exception):
    pass


class NetworkDown(Exception):
    pass


class ApiError(Exception):
    def __init__(self, status, reason):
        super().__init__(f"{status} {reason}")
        self.status = status
        self.reason = reason


def api(endpoint, **params):
    params["key"] = os.environ[KEY_NAME]
    r = None
    for attempt in range(5):
        try:
            r = requests.get(f"{BASE}/{endpoint}", params=params, timeout=30)
        except requests.RequestException:
            # timeouts / dropped connection (e.g. laptop woke from sleep)
            r = None
            wait = 5 * 3 ** attempt  # 5s, 15s, 45s, 135s...
            print(f"  network problem, retrying in {wait}s...")
            time.sleep(wait)
            continue
        if r.status_code == 200:
            time.sleep(0.1)  # small gap between calls to avoid bursts
            return r.json()
        try:
            errors = r.json().get("error", {}).get("errors", [])
            reason = errors[0].get("reason", "") if errors else ""
        except ValueError:
            reason = ""
        if reason in ("quotaExceeded", "dailyLimitExceeded"):
            raise QuotaExceeded()
        if endpoint == "search" and (
                r.status_code == 429
                or reason in ("rateLimitExceeded", "userRateLimitExceeded")):
            # the daily cap on search calls (100/day): waiting won't help
            raise QuotaExceeded()
        if r.status_code == 429 or reason in ("rateLimitExceeded", "userRateLimitExceeded"):
            wait = 10 * 3 ** attempt  # 10s, 30s, 90s, 270s...
            print(f"  rate limited, waiting {wait}s...")
            time.sleep(wait)
            continue
        if r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        raise ApiError(r.status_code, reason)
    if r is None:
        raise NetworkDown()  # still no connection after retries: stop cleanly
    if r.status_code == 429:
        raise QuotaExceeded()  # still limited after retries: stop cleanly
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
    """Search a random recent window so repeat queries surface different channels."""
    end = now - timedelta(days=random.randint(0, LOOKBACK_DAYS - WINDOW_DAYS))
    start = end - timedelta(days=WINDOW_DAYS)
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
            # favour emptier niches, but not exclusively (a low-yield niche
            # shouldn't eat the whole quota)
            niche = random.choices(
                open_niches, weights=[NICHE_MAX - niche_n[n] for n in open_niches])[0]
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
                    subs = ch["statistics"].get("subscriberCount")
                    if (band_n[TOP_BAND] >= BAND_MAX[TOP_BAND]
                            and subs and int(subs) > SKIP_SUBS_WHEN_TOP_FULL):
                        log(conn, cid, 0, "skipped_high_subs", None, niche)
                        conn.commit()
                        continue
                    st = ch["statistics"]
                    n_videos = int(st.get("videoCount", 0))
                    total_views = int(st.get("viewCount", 0))
                    if n_videos < MIN_VIDEOS:
                        log(conn, cid, 0, "too_few_videos", None, niche)
                        conn.commit()
                        continue
                    if LIFETIME_AVG_FLOOR and total_views / n_videos < LIFETIME_AVG_FLOOR:
                        log(conn, cid, 0, "low_lifetime_avg", None, niche)
                        conn.commit()
                        continue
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
        print("Hit the API quota or rate limit. Progress is saved; run again later.")
    except NetworkDown:
        print("Lost the network connection. Progress is saved; run again when you're online.")
    finally:
        conn.commit()
        conn.close()

    print("Bands:", band_n, "of", BAND_MAX)
    print("Niches:", niche_n, "cap", NICHE_MAX)


if __name__ == "__main__":
    main()
