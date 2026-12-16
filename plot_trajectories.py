import sqlite3
import pandas as pd
import matplotlib.pyplot as plt

con = sqlite3.connect("file:Channel.db?mode=ro", uri=True)
df = pd.read_sql_query("""
    SELECT s.video_id, v.title, v.channel_id, v.published_at,
           s.fetched_at, s.views, s.likes, s.comments
    FROM video_snapshots s
    JOIN videos v USING (video_id)
""", con, parse_dates=["published_at", "fetched_at"])

# age of the video at each snapshot, in days
df["age_days"] = (df["fetched_at"] - df["published_at"]).dt.total_seconds() / 86400

# keep videos tracked from near upload, with enough points to draw a curve
n = df.groupby("video_id").size()
first_age = df.groupby("video_id")["age_days"].min()
good = n[(n >= 8) & (first_age[n.index] <= 2)].index
d = df[df["video_id"].isin(good)].sort_values(["video_id", "age_days"])
print(len(good), "videos with a usable curve")

cols = ["views", "likes", "comments"]


fig, ax = plt.subplots(1, 3, figsize=(15, 4))
for a, col in zip(ax, cols):
    for vid, g in d.groupby("video_id"):
        g = g.dropna(subset=[col])
        if len(g) < 8 or g[col].iloc[-1] == 0:
            continue
        a.plot(g["age_days"], g[col] / g[col].iloc[-1], color="tab:blue", alpha=0.15)
    a.set_title(f"{col} (share of latest)")
    a.set_xlabel("days since upload")
plt.tight_layout()
fig.savefig("trajectories.png", dpi=200)
plt.show()
