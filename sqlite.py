import sqlite3

conn = sqlite3.connect('Channel.db')
conn.execute("PRAGMA foreign_keys = ON")
c = conn.cursor()

c.execute("""
CREATE TABLE IF NOT EXISTS channels (
    channel_id   TEXT PRIMARY KEY,   -- YouTube's UC... id
    link         TEXT,
    title        TEXT,
    subscribers  INTEGER,
    added_at     TEXT DEFAULT CURRENT_TIMESTAMP
)""")

c.execute("""
CREATE TABLE IF NOT EXISTS videos (
    video_id      TEXT PRIMARY KEY,
    channel_id    TEXT NOT NULL REFERENCES channels(channel_id),
    title         TEXT,
    published_at  TEXT,
    duration_sec  INTEGER
)""")

c.execute("""
CREATE TABLE IF NOT EXISTS video_snapshots (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id    TEXT NOT NULL REFERENCES videos(video_id),
    fetched_at  TEXT NOT NULL,
    views       INTEGER,
    likes       INTEGER,
    comments    INTEGER,
    UNIQUE (video_id, fetched_at)
)""")

c.execute("""
CREATE TABLE IF NOT EXISTS screening_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id    TEXT NOT NULL,
    screened_at   TEXT DEFAULT CURRENT_TIMESTAMP,
    passed        INTEGER,
    reason        TEXT,
    avg_views     REAL,
    median_views  REAL,
    niche         TEXT,
    band          TEXT
)""")

conn.commit()
conn.close()
