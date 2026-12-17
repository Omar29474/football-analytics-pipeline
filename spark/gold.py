"""Gold layer: analysis-ready tables built from Silver.

Reads  : <SILVER>/{matches,events,shots,passes}
Writes : <GOLD>/{team_match_stats,team_summary,player_summary,shot_map}  (Parquet, overwrite)

Notes
- Penalty shoot-out shots (period 5) are excluded from shot/xG stats.
- Only matches that actually have events are included.
"""
from pyspark.sql import functions as F

from common import GOLD, SILVER, get_spark


def write(df, name):
    df.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/{name}")


def build_team_match_stats(matches, played, shots, passes):
    home = matches.select(
        "match_id", "match_date", "stage",
        F.col("home_team_id").alias("team_id"), F.col("home_team").alias("team"),
        F.col("away_team_id").alias("opponent_id"), F.col("away_team").alias("opponent"),
        F.col("home_score").alias("goals_for"), F.col("away_score").alias("goals_against"),
        F.lit(True).alias("is_home"),
    )
    away = matches.select(
        "match_id", "match_date", "stage",
        F.col("away_team_id").alias("team_id"), F.col("away_team").alias("team"),
        F.col("home_team_id").alias("opponent_id"), F.col("home_team").alias("opponent"),
        F.col("away_score").alias("goals_for"), F.col("home_score").alias("goals_against"),
        F.lit(False).alias("is_home"),
    )
    team_rows = home.unionByName(away).join(played, "match_id", "inner")

    on_target = F.lower(F.col("outcome")).isin("goal", "saved", "saved to post")
    team_shots = shots.groupBy("match_id", "team_id").agg(
        F.count("*").alias("shots"),
        F.sum(F.when(on_target, 1).otherwise(0)).alias("shots_on_target"),
        F.round(F.sum("xg"), 3).alias("xg_for"),
    )
    team_passes = passes.groupBy("match_id", "team_id").agg(
        F.count("*").alias("passes"),
        F.sum(F.when(F.col("is_complete"), 1).otherwise(0)).alias("passes_completed"),
    )
    opponent_shots = team_shots.select(
        "match_id",
        F.col("team_id").alias("opponent_id"),
        F.col("xg_for").alias("xg_against"),
        F.col("shots").alias("shots_against"),
    )

    gf, ga = F.col("goals_for"), F.col("goals_against")
    return (
        team_rows.join(team_shots, ["match_id", "team_id"], "left")
        .join(team_passes, ["match_id", "team_id"], "left")
        .join(opponent_shots, ["match_id", "opponent_id"], "left")
        .fillna(0, subset=["shots", "shots_on_target", "xg_for", "passes",
                           "passes_completed", "xg_against", "shots_against"])
        .withColumn(
            "pass_accuracy",
            F.when(F.col("passes") > 0, F.round(F.col("passes_completed") / F.col("passes") * 100, 1)),
        )
        .withColumn("result", F.when(gf > ga, "W").when(gf == ga, "D").otherwise("L"))
        .withColumn("points", F.when(gf > ga, 3).when(gf == ga, 1).otherwise(0))
    )


def build_team_summary(tms):
    return (
        tms.groupBy("team_id", "team")
        .agg(
            F.count("*").alias("matches"),
            F.sum(F.when(F.col("result") == "W", 1).otherwise(0)).alias("wins"),
            F.sum(F.when(F.col("result") == "D", 1).otherwise(0)).alias("draws"),
            F.sum(F.when(F.col("result") == "L", 1).otherwise(0)).alias("losses"),
            F.sum("points").alias("points"),
            F.sum("goals_for").alias("goals_for"),
            F.sum("goals_against").alias("goals_against"),
            F.sum("shots").alias("shots"),
            F.sum("shots_on_target").alias("shots_on_target"),
            F.round(F.sum("xg_for"), 2).alias("xg_for"),
            F.round(F.sum("xg_against"), 2).alias("xg_against"),
            F.sum("passes").alias("passes"),
            F.sum("passes_completed").alias("passes_completed"),
        )
        .withColumn("goal_diff", F.col("goals_for") - F.col("goals_against"))
        .withColumn("xg_diff", F.round(F.col("xg_for") - F.col("xg_against"), 2))
        .withColumn(
            "pass_accuracy",
            F.round(F.col("passes_completed") / F.col("passes") * 100, 1),
        )
    )


def build_player_summary(shots, passes):
    player_shots = shots.groupBy("player_id").agg(
        F.first("player").alias("player"),
        F.first("team").alias("team"),
        F.count("*").alias("shots"),
        F.sum(F.col("is_goal").cast("int")).alias("goals"),
        F.round(F.sum("xg"), 2).alias("xg"),
    )
    player_passes = passes.groupBy("player_id").agg(
        F.first("player").alias("player_p"),
        F.first("team").alias("team_p"),
        F.count("*").alias("passes"),
        F.sum(F.col("is_complete").cast("int")).alias("passes_completed"),
        F.sum(F.col("shot_assist").cast("int")).alias("key_passes"),
        F.sum(F.col("goal_assist").cast("int")).alias("assists"),
    )
    return (
        player_shots.join(player_passes, "player_id", "full_outer")
        .select(
            "player_id",
            F.coalesce("player", "player_p").alias("player"),
            F.coalesce("team", "team_p").alias("team"),
            "shots", "goals", "xg", "passes", "passes_completed", "key_passes", "assists",
        )
        .where(F.col("player_id").isNotNull())
        .fillna(0, subset=["shots", "goals", "xg", "passes", "passes_completed", "key_passes", "assists"])
        .withColumn("goals_minus_xg", F.round(F.col("goals") - F.col("xg"), 2))
        .withColumn(
            "pass_accuracy",
            F.when(F.col("passes") > 0, F.round(F.col("passes_completed") / F.col("passes") * 100, 1)),
        )
    )


def build_shot_map(matches, shots):
    labels = matches.select(
        "match_id", "match_date",
        F.concat_ws(" vs ", "home_team", "away_team").alias("match"),
    )
    return shots.join(labels, "match_id", "inner").select(
        "match_id", "match", "match_date", "team", "player", "minute",
        "x", "y", "end_x", "end_y", "xg", "outcome", "is_goal", "body_part", "shot_type",
    )


def main():
    spark = get_spark("gold")

    matches = spark.read.parquet(f"{SILVER}/matches")
    played = spark.read.parquet(f"{SILVER}/events").select("match_id").distinct()
    shots = spark.read.parquet(f"{SILVER}/shots").where(~F.col("is_shootout"))
    passes = spark.read.parquet(f"{SILVER}/passes")

    tms = build_team_match_stats(matches, played, shots, passes).cache()
    team_summary = build_team_summary(tms)
    player_summary = build_player_summary(shots, passes)
    shot_map = build_shot_map(matches, shots)

    write(tms, "team_match_stats")
    write(team_summary, "team_summary")
    write(player_summary, "player_summary")
    write(shot_map, "shot_map")

    print("gold.team_match_stats :", spark.read.parquet(f"{GOLD}/team_match_stats").count(), "rows")
    print("gold.team_summary     :", spark.read.parquet(f"{GOLD}/team_summary").count(), "rows")
    print("gold.player_summary   :", spark.read.parquet(f"{GOLD}/player_summary").count(), "rows")
    print("gold.shot_map         :", spark.read.parquet(f"{GOLD}/shot_map").count(), "rows")

    print("\nTop teams (points, goal difference):")
    (
        spark.read.parquet(f"{GOLD}/team_summary")
        .orderBy(F.desc("points"), F.desc("goal_diff"))
        .select("team", "matches", "points", "goals_for", "goals_against", "xg_for", "xg_against")
        .show(10, truncate=False)
    )
    print("Top players by xG:")
    (
        spark.read.parquet(f"{GOLD}/player_summary")
        .orderBy(F.desc("xg"))
        .select("player", "team", "shots", "goals", "xg", "goals_minus_xg")
        .show(10, truncate=False)
    )
    spark.stop()


if __name__ == "__main__":
    main()
