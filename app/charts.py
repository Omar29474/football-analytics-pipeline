"""Plotly figure builders (no Streamlit import)."""
import plotly.express as px
import plotly.graph_objects as go

LINE = dict(color="rgba(255,255,255,0.85)", width=1.5)


def goals_vs_xg_teams(teams):
    fig = px.scatter(
        teams, x="xg_for", y="goals_for", text="team",
        hover_data={"matches": True, "xg_for": ":.1f", "goals_for": True},
        labels={"xg_for": "Expected goals (xG)", "goals_for": "Goals scored"},
    )
    top = float(max(teams["xg_for"].max(), teams["goals_for"].max())) + 1
    fig.add_trace(go.Scatter(x=[0, top], y=[0, top], mode="lines", name="goals = xG",
                             line=dict(dash="dash", color="gray"), hoverinfo="skip"))
    fig.update_traces(textposition="top center", selector=dict(mode="markers+text"))
    fig.update_layout(height=520, showlegend=False, margin=dict(l=10, r=10, t=30, b=10))
    return fig


def team_xg_by_match(matches):
    fig = go.Figure()
    fig.add_bar(x=matches["opponent"], y=matches["xg_for"], name="xG for", marker_color="#2ecc71")
    fig.add_bar(x=matches["opponent"], y=matches["xg_against"], name="xG against", marker_color="#e74c3c")
    fig.update_layout(barmode="group", height=380, yaxis_title="xG", xaxis_title="Opponent",
                      margin=dict(l=10, r=10, t=30, b=10), legend=dict(orientation="h", y=1.1))
    return fig


def players_goals_vs_xg(df):
    fig = px.scatter(
        df, x="xg", y="goals", size="shots", hover_name="player",
        hover_data={"team": True, "shots": True, "xg": ":.2f", "goals": True},
        labels={"xg": "Expected goals (xG)", "goals": "Goals"},
    )
    top = float(max(df["xg"].max(), df["goals"].max())) + 1 if len(df) else 1
    fig.add_trace(go.Scatter(x=[0, top], y=[0, top], mode="lines", name="goals = xG",
                             line=dict(dash="dash", color="gray"), hoverinfo="skip"))
    fig.update_layout(height=480, showlegend=False, margin=dict(l=10, r=10, t=30, b=10))
    return fig


def top_xg_bar(df, n):
    top = df.sort_values("xg", ascending=False).head(n).iloc[::-1]
    fig = px.bar(top, x="xg", y="player", orientation="h", hover_data=["team", "shots", "goals"],
                 labels={"xg": "xG", "player": ""})
    fig.update_layout(height=max(320, 26 * len(top) + 80), margin=dict(l=10, r=10, t=30, b=10))
    return fig


def _pitch_shapes():
    """Attacking half of a 120 x 80 StatsBomb pitch (goal on the right, y axis points down)."""
    shapes = []

    def rect(x0, y0, x1, y1):
        shapes.append(dict(type="rect", x0=x0, y0=y0, x1=x1, y1=y1, line=LINE, layer="below"))

    rect(60, 0, 120, 80)      # outline (half pitch)
    rect(102, 18, 120, 62)    # penalty area
    rect(114, 30, 120, 50)    # six-yard box
    rect(120, 36, 122, 44)    # goal
    shapes.append(dict(type="circle", x0=60 - 9.15, y0=40 - 9.15, x1=60 + 9.15, y1=40 + 9.15,
                       line=LINE, layer="below"))   # centre circle (right half is visible)
    return shapes


def shot_map(df):
    fig = go.Figure()
    for label, subset, color, symbol in (
        ("Shot", df[~df["is_goal"]], "rgba(255,255,255,0.6)", "circle"),
        ("Goal", df[df["is_goal"]], "#ffd60a", "star"),
    ):
        sizes = (6 + subset["xg"].fillna(0) * 40).clip(upper=34)
        fig.add_trace(go.Scatter(
            x=subset["x"], y=subset["y"], mode="markers", name=label,
            marker=dict(size=sizes, color=color, symbol=symbol, line=dict(color="#111", width=1)),
            customdata=subset[["player", "team", "minute", "xg", "outcome", "match"]].to_numpy(),
            hovertemplate=("<b>%{customdata[0]}</b> (%{customdata[1]})<br>%{customdata[5]}"
                           "<br>Minute %{customdata[2]} | xG %{customdata[3]:.2f}"
                           "<br>%{customdata[4]}<extra></extra>"),
        ))
    fig.update_layout(
        height=640, shapes=_pitch_shapes(),
        plot_bgcolor="#2e7d32", paper_bgcolor="rgba(0,0,0,0)",
        xaxis=dict(range=[58, 123], visible=False),
        yaxis=dict(range=[80, 0], visible=False, scaleanchor="x", scaleratio=1),
        margin=dict(l=0, r=0, t=10, b=0), legend=dict(orientation="h", y=1.04),
    )
    return fig
