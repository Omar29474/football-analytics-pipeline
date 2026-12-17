"""Silver layer: clean, typed, flattened tables built from the raw StatsBomb JSON (Bronze).

Reads  : <BRONZE>/statsbomb/{matches,events,lineups}
Writes : <SILVER>/{matches,events,shots,passes,lineups}   (Parquet, overwrite = idempotent)
"""
from pyspark.sql import functions as F

from common import BRONZE, SILVER, get_spark

# Only the fields we need are declared; everything else in the JSON is ignored.
MATCHES_DDL = """
`match_id` BIGINT, `match_date` STRING, `kick_off` STRING,
`competition` STRUCT<`competition_id`: INT, `competition_name`: STRING, `country_name`: STRING>,
`season` STRUCT<`season_id`: INT, `season_name`: STRING>,
`home_team` STRUCT<`home_team_id`: INT, `home_team_name`: STRING>,
`away_team` STRUCT<`away_team_id`: INT, `away_team_name`: STRING>,
`home_score` INT, `away_score` INT, `match_week` INT,
`competition_stage` STRUCT<`id`: INT, `name`: STRING>,
`stadium` STRUCT<`id`: INT, `name`: STRING>
"""

EVENTS_DDL = """
`id` STRING, `index` INT, `period` INT, `minute` INT, `second` INT,
`type` STRUCT<`id`: INT, `name`: STRING>,
`possession` INT,
`possession_team` STRUCT<`id`: INT, `name`: STRING>,
`play_pattern` STRUCT<`id`: INT, `name`: STRING>,
`team` STRUCT<`id`: INT, `name`: STRING>,
`player` STRUCT<`id`: INT, `name`: STRING>,
`position` STRUCT<`id`: INT, `name`: STRING>,
`location` ARRAY<DOUBLE>,
`duration` DOUBLE,
`under_pressure` BOOLEAN,
`shot` STRUCT<`statsbomb_xg`: DOUBLE, `end_location`: ARRAY<DOUBLE>,
              `outcome`: STRUCT<`id`: INT, `name`: STRING>,
              `body_part`: STRUCT<`id`: INT, `name`: STRING>,
              `technique`: STRUCT<`id`: INT, `name`: STRING>,
              `type`: STRUCT<`id`: INT, `name`: STRING>,
              `first_time`: BOOLEAN>,
`pass` STRUCT<`recipient`: STRUCT<`id`: INT, `name`: STRING>, `length`: DOUBLE, `angle`: DOUBLE,
              `height`: STRUCT<`id`: INT, `name`: STRING>, `end_location`: ARRAY<DOUBLE>,
              `outcome`: STRUCT<`id`: INT, `name`: STRING>,
              `goal_assist`: BOOLEAN, `shot_assist`: BOOLEAN>
"""

LINEUPS_DDL = """
`team_id` INT, `team_name` STRING,
`lineup` ARRAY<STRUCT<`player_id`: INT, `player_name`: STRING, `player_nickname`: STRING,
                      `jersey_number`: INT, `country`: STRUCT<`id`: INT, `name`: STRING>>>
"""


def read_json(spark, ddl, path):
    # StatsBomb files are JSON arrays -> multiLine
    return spark.read.schema(ddl).option("multiLine", "true").json(path)


def build_matches(spark):
    df = read_json(spark, MATCHES_DDL, f"{BRONZE}/statsbomb/matches/*/*.json")
    return (
        df.select(
            "match_id",
            F.to_date("match_date").alias("match_date"),
            "kick_off",
            F.col("competition.competition_name").alias("competition"),
            F.col("season.season_name").alias("season"),
            F.col("competition_stage.name").alias("stage"),
            F.col("stadium.name").alias("stadium"),
            F.col("home_team.home_team_id").alias("home_team_id"),
            F.col("home_team.home_team_name").alias("home_team"),
            F.col("away_team.away_team_id").alias("away_team_id"),
            F.col("away_team.away_team_name").alias("away_team"),
            "home_score",
            "away_score",
        )
        .where(F.col("match_id").isNotNull())
        .dropDuplicates(["match_id"])
    )


def build_events_base(spark):
    df = read_json(spark, EVENTS_DDL, f"{BRONZE}/statsbomb/events/*.json")
    return (
        df.withColumn(
            "match_id",
            F.regexp_extract(F.input_file_name(), r"/events/(\d+)\.json", 1).cast("long"),
        )
        .select(
            F.col("id").alias("event_id"),
            "match_id",
            F.col("index").alias("event_index"),
            "period",
            "minute",
            "second",
            F.col("type.name").alias("event_type"),
            F.col("team.id").alias("team_id"),
            F.col("team.name").alias("team"),
            F.col("player.id").alias("player_id"),
            F.col("player.name").alias("player"),
            F.col("position.name").alias("position"),
            F.col("location")[0].alias("x"),
            F.col("location")[1].alias("y"),
            "possession",
            F.col("possession_team.name").alias("possession_team"),
            F.col("play_pattern.name").alias("play_pattern"),
            F.coalesce(F.col("under_pressure"), F.lit(False)).alias("under_pressure"),
            "duration",
            "shot",
            "pass",
        )
        .where(F.col("event_id").isNotNull())
        .dropDuplicates(["event_id"])
    )


def build_shots(base):
    return base.where(F.col("event_type") == "Shot").select(
        "event_id", "match_id", "period", "minute", "second",
        "team_id", "team", "player_id", "player", "x", "y",
        F.col("shot.statsbomb_xg").alias("xg"),
        F.col("shot.outcome.name").alias("outcome"),
        F.col("shot.body_part.name").alias("body_part"),
        F.col("shot.technique.name").alias("technique"),
        F.col("shot.type.name").alias("shot_type"),
        F.coalesce(F.col("shot.first_time"), F.lit(False)).alias("first_time"),
        F.col("shot.end_location")[0].alias("end_x"),
        F.col("shot.end_location")[1].alias("end_y"),
        (F.col("shot.outcome.name") == "Goal").alias("is_goal"),
        (F.col("period") == 5).alias("is_shootout"),  # penalty shoot-out shots
    )


def build_passes(base):
    return base.where(F.col("event_type") == "Pass").select(
        "event_id", "match_id", "period", "minute", "second",
        "team_id", "team", "player_id", "player",
        F.col("pass.recipient.id").alias("recipient_id"),
        F.col("pass.recipient.name").alias("recipient"),
        "x", "y",
        F.col("pass.end_location")[0].alias("end_x"),
        F.col("pass.end_location")[1].alias("end_y"),
        F.col("pass.length").alias("length"),
        F.col("pass.height.name").alias("height"),
        F.col("pass.outcome.name").alias("outcome"),
        F.col("pass.outcome.name").isNull().alias("is_complete"),  # no outcome = completed
        F.coalesce(F.col("pass.goal_assist"), F.lit(False)).alias("goal_assist"),
        F.coalesce(F.col("pass.shot_assist"), F.lit(False)).alias("shot_assist"),
    )


def build_lineups(spark):
    df = read_json(spark, LINEUPS_DDL, f"{BRONZE}/statsbomb/lineups/*.json")
    return (
        df.withColumn(
            "match_id",
            F.regexp_extract(F.input_file_name(), r"/lineups/(\d+)\.json", 1).cast("long"),
        )
        .select("match_id", "team_id", "team_name", F.explode("lineup").alias("p"))
        .select(
            "match_id",
            "team_id",
            "team_name",
            F.col("p.player_id").alias("player_id"),
            F.col("p.player_name").alias("player_name"),
            F.col("p.jersey_number").alias("jersey_number"),
            F.col("p.country.name").alias("country"),
        )
    )


def write(df, name, partition_by=None):
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(f"{SILVER}/{name}")


def main():
    spark = get_spark("silver")

    matches = build_matches(spark)
    write(matches, "matches")
    print(f"silver.matches : {spark.read.parquet(f'{SILVER}/matches').count()} rows")

    base = build_events_base(spark).cache()
    events = base.drop("shot", "pass")
    write(events, "events", partition_by="match_id")
    print(f"silver.events  : {spark.read.parquet(f'{SILVER}/events').count()} rows")

    write(build_shots(base), "shots")
    print(f"silver.shots   : {spark.read.parquet(f'{SILVER}/shots').count()} rows")

    write(build_passes(base), "passes")
    print(f"silver.passes  : {spark.read.parquet(f'{SILVER}/passes').count()} rows")

    write(build_lineups(spark), "lineups")
    print(f"silver.lineups : {spark.read.parquet(f'{SILVER}/lineups').count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
