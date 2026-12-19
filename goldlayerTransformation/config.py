from pathlib import Path

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Silver layer input
SILVER_DELTA_PATH = PROJECT_ROOT / "silver_delta"

# Gold layer output
GOLD_DELTA_PATH = PROJECT_ROOT / "gold_delta"

# Silver tables
SILVER_TABLES = {
    "artist": SILVER_DELTA_PATH / "DimArtist",
    "date": SILVER_DELTA_PATH / "DimDate",
    "track": SILVER_DELTA_PATH / "DimTrack",
    "user": SILVER_DELTA_PATH / "DimUser",
    "fact_stream": SILVER_DELTA_PATH / "FactStream"
}

# Gold tables
GOLD_TABLES = {
    "artist_analytics": GOLD_DELTA_PATH / "gold_artist_analytics",
    "track_analytics": GOLD_DELTA_PATH / "gold_track_analytics",
    "user_analytics": GOLD_DELTA_PATH / "gold_user_analytics",
    "genre_analytics": GOLD_DELTA_PATH / "gold_genre_analytics",
    "fact_stream_analytics": GOLD_DELTA_PATH / "gold_fact_stream_analytics",
    "daily_listening": GOLD_DELTA_PATH / "gold_daily_listening"
}
