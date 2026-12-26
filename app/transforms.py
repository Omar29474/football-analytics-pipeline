"""Pure pandas helpers (no Streamlit / Plotly) so the logic is easy to test."""
import pandas as pd

STANDINGS_COLUMNS = [
    "team", "matches", "wins", "draws", "losses", "points",
    "goals_for", "goals_against", "goal_diff", "xg_for", "xg_against", "xg_diff", "pass_accuracy",
]


def overview_kpis(tms: pd.DataFrame) -> dict:
    matches = tms["match_id"].nunique()
    goals = int(tms["goals_for"].sum())
    return {
        "matches": int(matches),
        "goals": goals,
        "goals_per_match": round(goals / matches, 2) if matches else 0.0,
        "total_xg": round(float(tms["xg_for"].sum()), 1),
    }


def standings(teams: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in STANDINGS_COLUMNS if c in teams.columns]
    return teams.sort_values(["points", "goal_diff", "goals_for"], ascending=False)[cols].reset_index(drop=True)


def team_matches(tms: pd.DataFrame, team: str) -> pd.DataFrame:
    df = tms[tms["team"] == team].sort_values("match_date").copy()
    df["score"] = df["goals_for"].astype(int).astype(str) + " - " + df["goals_against"].astype(int).astype(str)
    return df.reset_index(drop=True)


def players_filtered(players: pd.DataFrame, min_shots: int) -> pd.DataFrame:
    return players[players["shots"] >= min_shots].copy()


def filter_shots(shots: pd.DataFrame, team: str | None = None, player: str | None = None,
                 goals_only: bool = False) -> pd.DataFrame:
    df = shots
    if team:
        df = df[df["team"] == team]
    if player:
        df = df[df["player"] == player]
    if goals_only:
        df = df[df["is_goal"]]
    return df.copy()


def shot_summary(df: pd.DataFrame) -> dict:
    n = len(df)
    goals = int(df["is_goal"].sum()) if n else 0
    xg = float(df["xg"].sum()) if n else 0.0
    return {"shots": n, "goals": goals, "xg": round(xg, 2), "goals_minus_xg": round(goals - xg, 2)}
