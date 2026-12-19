
from read_silver import read_silver
from write_gold import write_gold

from artist_analytics import transform_artist_analytics
from track_analytics import transform_track_analytics
from user_analytics import transform_user_analytics
from genre_analytics import transform_genre_analytics
from daily_listening import transform_daily_listening
from fact_stream_analytics import transform_fact_stream_analytics


def run_gold_pipeline(spark):

    print("\n========== GOLD LAYER STARTED ==========")

    # Step 1: Read Silver Delta tables
    silver_data = read_silver(spark)

    artist_df = silver_data["artist"]
    track_df = silver_data["track"]
    user_df = silver_data["user"]
    date_df = silver_data["date"]
    fact_df = silver_data["fact_stream"]

    # Step 2: Artist Analytics
    print("\nProcessing Artist Analytics...")

    gold_artist_df = transform_artist_analytics(artist_df)
    write_gold(gold_artist_df, "artist_analytics")

    # Step 3: Track Analytics
    print("\nProcessing Track Analytics...")

    gold_track_df = transform_track_analytics(track_df)
    write_gold(gold_track_df, "track_analytics")

    # Step 4: User Analytics
    print("\nProcessing User Analytics...")

    gold_user_df = transform_user_analytics(user_df)
    write_gold(gold_user_df, "user_analytics")

    # Step 5: Genre Analytics
    print("\nProcessing Genre Analytics...")

    gold_genre_df = transform_genre_analytics(artist_df)
    write_gold(gold_genre_df, "genre_analytics")

    # Step 6: Daily Analytics
    print("\nProcessing Daily Analytics...")

    gold_daily_df = transform_daily_listening(date_df)
    write_gold(gold_daily_df, "daily_listening")

    # Step 7: Fact Stream Analytics
    print("\nProcessing Fact Stream Analytics...")

    gold_fact_df = transform_fact_stream_analytics(
        fact_df,
        user_df,
        track_df,
        artist_df,
        date_df
    )

    write_gold(
        gold_fact_df,
        "fact_stream_analytics"
    )

    print("\n========== GOLD LAYER COMPLETED ==========")
