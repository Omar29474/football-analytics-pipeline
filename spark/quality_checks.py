"""Data quality checks on Silver and Gold. Exits with code 1 if any ERROR check fails.

Severity "error"   -> pipeline should stop.
Severity "warning" -> worth looking at, but expected in some cases (e.g. own goals).
"""
import sys

from pyspark.sql import functions as F

from common import GOLD, SILVER, get_spark

results = []


def check(name, passed, detail="", severity="error"):
    results.append((name, passed, detail, severity))


def main():
    spark = get_spark("quality_checks")
    matches = spark.read.parquet(f"{SILVER}/matches")
    events = spark.read.parquet(f"{SILVER}/events")
    shots = spark.read.parquet(f"{SILVER}/shots")
    passes = spark.read.parquet(f"{SILVER}/passes")
    tms = spark.read.parquet(f"{GOLD}/team_match_stats")

    # --- Silver: keys ---------------------------------------------------------
    n = matches.count()
    check("matches: not empty", n > 0, f"{n} rows")
    null_ids = matches.where(F.col("match_id").isNull()).count()
    dup = n - matches.select("match_id").distinct().count()
    check("matches: match_id not null and unique", null_ids == 0 and dup == 0,
          f"nulls={null_ids}, duplicates={dup}")

    n_events = events.count()
    dup_events = n_events - events.select("event_id").distinct().count()
    check("events: event_id unique", dup_events == 0, f"{n_events} rows, duplicates={dup_events}")

    orphans = (
        events.select("match_id").distinct()
        .join(matches.select("match_id"), "match_id", "left_anti").count()
    )
    check("events: every match_id exists in matches", orphans == 0, f"orphan matches={orphans}")

    # --- Silver: value ranges -------------------------------------------------
    bad_xg = shots.where(F.col("xg").isNull() | (F.col("xg") < 0) | (F.col("xg") > 1)).count()
    check("shots: xg between 0 and 1", bad_xg == 0, f"invalid rows={bad_xg}")

    bad_xy = shots.where(
        F.col("x").isNull() | (F.col("x") < 0) | (F.col("x") > 120)
        | F.col("y").isNull() | (F.col("y") < 0) | (F.col("y") > 80)
    ).count()
    check("shots: coordinates inside the 120x80 pitch", bad_xy == 0, f"invalid rows={bad_xy}")

    null_players = passes.where(F.col("player_id").isNull()).count()
    check("passes: player_id not null", null_players == 0, f"nulls={null_players}")

    # --- Gold -----------------------------------------------------------------
    rows_per_match = tms.groupBy("match_id").count().where(F.col("count") != 2).count()
    check("team_match_stats: exactly 2 teams per match", rows_per_match == 0,
          f"matches with != 2 rows={rows_per_match}")

    bad_acc = tms.where((F.col("pass_accuracy") < 0) | (F.col("pass_accuracy") > 100)).count()
    check("team_match_stats: pass_accuracy between 0 and 100", bad_acc == 0, f"invalid rows={bad_acc}")

    # --- Reconciliation (warning): goals from shots vs official score ----------
    shot_goals = shots.where((F.col("is_goal")) & (~F.col("is_shootout"))).count()
    score_goals = tms.agg(F.sum("goals_for")).collect()[0][0] or 0
    diff = score_goals - shot_goals
    check("goals: official score vs goals from shot events", diff == 0,
          f"score={score_goals}, shot goals={shot_goals}, difference={diff} (own goals explain small gaps)",
          severity="warning")

    # --- Report ---------------------------------------------------------------
    failed_errors = 0
    print("\nQUALITY REPORT")
    print("-" * 70)
    for name, passed, detail, severity in results:
        status = "PASS" if passed else ("FAIL" if severity == "error" else "WARN")
        if not passed and severity == "error":
            failed_errors += 1
        print(f"[{status}] {name} | {detail}")
    print("-" * 70)
    print(f"{len(results)} checks, {failed_errors} errors")
    spark.stop()
    sys.exit(1 if failed_errors else 0)


if __name__ == "__main__":
    main()
