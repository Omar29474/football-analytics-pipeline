"""FIFA World Cup 2022 analytics dashboard (Streamlit).

Reads the Gold layer of the football pipeline: PostgreSQL when DATABASE_URL is set,
otherwise the Parquet snapshots in ./snapshot (used for the public deployment).
"""
import streamlit as st

import charts
import transforms
from data_access import data_source_label, load_table

st.set_page_config(page_title="World Cup 2022 Analytics", page_icon="⚽", layout="wide")

st.title("⚽ FIFA World Cup 2022 · Football Analytics")
st.caption(
    "End-to-end data engineering project: StatsBomb open data → Python extractors → AWS S3 (Bronze) → "
    "PySpark (Silver/Gold) → PostgreSQL → this app. Orchestrated with Airflow, packaged with Docker."
)

try:
    teams = load_table("team_summary")
    tms = load_table("team_match_stats")
    players = load_table("player_summary")
    shots = load_table("shot_map")
except FileNotFoundError as exc:
    st.error(str(exc))
    st.stop()

tab_overview, tab_team, tab_players, tab_shots = st.tabs(["Overview", "Teams", "Players", "Shot map"])

# ---------------------------------------------------------------- Overview
with tab_overview:
    k = transforms.overview_kpis(tms)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Matches", k["matches"])
    c2.metric("Goals", k["goals"])
    c3.metric("Goals per match", k["goals_per_match"])
    c4.metric("Total xG", k["total_xg"])

    st.subheader("Team table")
    st.dataframe(transforms.standings(teams), hide_index=True)

    st.subheader("Goals vs expected goals (xG)")
    st.caption("Teams above the dashed line scored more than their chances suggested; teams below scored fewer.")
    st.plotly_chart(charts.goals_vs_xg_teams(teams))

# ---------------------------------------------------------------- Teams
with tab_team:
    team_names = sorted(teams["team"].unique())
    default = team_names.index("Argentina") if "Argentina" in team_names else 0
    team = st.selectbox("Team", team_names, index=default)
    row = teams[teams["team"] == team].iloc[0]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Points", int(row["points"]))
    c2.metric("Goals for / against", f'{int(row["goals_for"])} / {int(row["goals_against"])}')
    c3.metric("xG for", round(float(row["xg_for"]), 1))
    c4.metric("xG against", round(float(row["xg_against"]), 1))
    c5.metric("Pass accuracy", f'{float(row["pass_accuracy"]):.1f}%')

    matches = transforms.team_matches(tms, team)
    st.subheader("Match by match")
    st.dataframe(
        matches[["match_date", "stage", "opponent", "score", "result",
                 "xg_for", "xg_against", "shots", "shots_on_target", "pass_accuracy"]],
        hide_index=True,
    )
    st.plotly_chart(charts.team_xg_by_match(matches))

# ---------------------------------------------------------------- Players
with tab_players:
    c1, c2 = st.columns(2)
    min_shots = c1.slider("Minimum shots", 1, 20, 5)
    top_n = c2.slider("Players in the bar chart", 5, 30, 15)
    filtered = transforms.players_filtered(players, min_shots)

    if filtered.empty:
        st.info("No players match this filter.")
    else:
        st.subheader("Top players by xG")
        st.plotly_chart(charts.top_xg_bar(filtered, top_n))
        st.subheader("Goals vs xG")
        st.caption("Above the dashed line = finishing better than the chance quality suggests.")
        st.plotly_chart(charts.players_goals_vs_xg(filtered))
        st.dataframe(
            filtered.sort_values("xg", ascending=False)[
                ["player", "team", "shots", "goals", "xg", "goals_minus_xg", "key_passes", "assists", "pass_accuracy"]
            ],
            hide_index=True,
        )

# ---------------------------------------------------------------- Shot map
with tab_shots:
    c1, c2, c3 = st.columns([2, 2, 1])
    team_choice = c1.selectbox("Team", ["All teams"] + sorted(shots["team"].dropna().unique()), key="sm_team")
    team_filter = None if team_choice == "All teams" else team_choice
    pool = transforms.filter_shots(shots, team=team_filter)
    player_choice = c2.selectbox("Player", ["All players"] + sorted(pool["player"].dropna().unique()), key="sm_player")
    player_filter = None if player_choice == "All players" else player_choice
    goals_only = c3.checkbox("Goals only")

    view = transforms.filter_shots(shots, team=team_filter, player=player_filter, goals_only=goals_only)
    s = transforms.shot_summary(view)
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Shots", s["shots"])
    m2.metric("Goals", s["goals"])
    m3.metric("xG", s["xg"])
    m4.metric("Goals - xG", s["goals_minus_xg"])

    if view.empty:
        st.info("No shots for this selection.")
    else:
        st.plotly_chart(charts.shot_map(view))
        st.caption("Marker size = shot quality (xG). Stars are goals. Attacking left to right, penalty shoot-outs excluded.")

st.divider()
st.caption(
    f"Data: [StatsBomb Open Data](https://github.com/hudl/open-data) · Source of this session: {data_source_label()} · "
    "Built by Omar Ahmed"
)
