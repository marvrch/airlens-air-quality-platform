from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import pydeck as pdk
import streamlit as st

from serving.read_data_duckdb import get_latest_snapshot_path, read_data


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SCALE_LABELS = {
    "openweather-1-5": "OpenWeather AQI, 1 to 5",
    "us-epa-0-500": "WAQI US EPA AQI, 0 to 500",
}

POLLUTANTS = {
    "PM2.5 (ug/m3)": "pm25_ugm3",
    "PM10 (ug/m3)": "pm10_ugm3",
    "O3 (ug/m3)": "o3_ugm3",
    "NO2 (ug/m3)": "no2_ugm3",
}

LATEST_SNAPSHOT_PATH = get_latest_snapshot_path()


@st.cache_data
def load_data(
    latest_snapshot_path: Path,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Load air quality, daily summaries, and station metadata from one snapshot.

    Return the three DataFrames sorted for display. Streamlit caches the
    result for the supplied snapshot path.
    """
    air = read_data(latest_snapshot_path, "mart_city_air_quality.parquet")
    daily = read_data(latest_snapshot_path, "mart_city_daily.parquet")
    stations = read_data(latest_snapshot_path, "mart_stations.parquet")

    air = air.sort_values("measured_at_utc")
    daily = daily.sort_values("measurement_date")
    stations = stations.sort_values(["query_city", "station_name"])

    return air, daily, stations


def aqi_color(value: float, scale: str) -> list[int]:
    """Map an AQI reading to its scale's RGBA color.

    Use gray for missing readings. The fourth channel controls opacity.
    """
    if pd.isna(value):
        return [110, 110, 110, 180]
    if scale == "openweather-1-5":
        palette = {
            1: [42, 157, 143, 190],
            2: [233, 196, 106, 190],
            3: [244, 162, 97, 190],
            4: [231, 111, 81, 190],
            5: [157, 78, 221, 190],
        }
        return palette.get(int(round(value)), [110, 110, 110, 180])
    if value <= 50:
        return [42, 157, 143, 190]
    if value <= 100:
        return [233, 196, 106, 190]
    if value <= 150:
        return [244, 162, 97, 190]
    if value <= 200:
        return [231, 111, 81, 190]
    if value <= 300:
        return [157, 78, 221, 190]
    return [128, 0, 38, 210]


st.set_page_config(page_title="AirLens | Global air quality", page_icon="🌍", layout="wide")

# Keep styling small; native Streamlit containers handle the rest of the layout.
# Theme variables keep the panels readable in both light and dark mode.
st.markdown(
    """
    <style>
        .block-container {
            max-width: 1440px;
            /* Leave room for Streamlit's fixed toolbar above the page. */
            padding-top: 5rem;
            padding-bottom: 2rem;
        }
        h1 { letter-spacing: -0.045em; }
        h2, h3 { letter-spacing: -0.025em; }
        .airlens-hero {
            box-sizing: border-box;
            width: 100%;
            height: auto;
            padding: 1.6rem 1.8rem;
            margin-bottom: 0.6rem;
            border: 1px solid rgba(42, 157, 143, 0.25);
            border-radius: 20px;
            background: linear-gradient(120deg, rgba(42, 157, 143, 0.12), transparent);
        }
        .airlens-hero h1 {
            font-size: clamp(1.9rem, 3.5vw, 2.75rem);
            line-height: 1.25;
            margin: 0.7rem 0;
            padding: 0;
            overflow-wrap: break-word;
        }
        .airlens-hero p {
            margin: 0;
            line-height: 1.65;
            opacity: 0.8;
            overflow-wrap: break-word;
        }
        .airlens-eyebrow {
            color: #2a9d8f;
            font-size: 0.75rem;
            font-weight: 700;
            letter-spacing: 0.14em;
            line-height: 1.6;
        }
        @media (max-width: 640px) {
            .block-container {
                padding-top: 4.5rem;
                padding-left: 1rem;
                padding-right: 1rem;
            }
            .airlens-hero {
                padding: 1.2rem;
            }
        }
        .map-legend {
            display: flex;
            flex-wrap: wrap;
            gap: 0.5rem 1.1rem;
            margin: 0.3rem 0 0.6rem;
            font-size: 0.8rem;
            color: var(--text-color);
        }
        .legend-dot {
            display: inline-block;
            width: 9px;
            height: 9px;
            margin-right: 0.4rem;
            border-radius: 50%;
        }
    </style>
    """,
    unsafe_allow_html=True,
)

# One HTML block keeps the header height in sync when its text wraps.
st.markdown(
    """
    <section class="airlens-hero" aria-labelledby="airlens-title">
        <div class="airlens-eyebrow">AIRLENS · AIR QUALITY EXPLORER</div>
        <h1 id="airlens-title">A clearer view of the air.</h1>
        <p>Explore city air quality, pollutant trends, and monitoring coverage.
        AQI comparisons always stay within the selected source scale.</p>
    </section>
    """,
    unsafe_allow_html=True,
)

if not LATEST_SNAPSHOT_PATH:
    st.error("The serving parquet files are missing. Run `python serving/export_gold.py` first.")
    st.stop()

air, daily, stations = load_data(LATEST_SNAPSHOT_PATH)

st.caption(
    f"Export snapshot: {LATEST_SNAPSHOT_PATH.name}  ·  "
    f"{air['city'].nunique()} cities  ·  {len(stations):,} station registry rows"
)


# Global map: retain the existing latest-reading-per-city selection.
with st.container(border=True):
    map_heading, map_filter = st.columns([2, 1])
    with map_heading:
        st.subheader("Global overview")
        st.caption("Latest available reading per city. Hover over a marker for details.")
    with map_filter:
        map_scale = st.selectbox(
            "Map AQI scale",
            options=list(SCALE_LABELS),
            format_func=lambda scale: SCALE_LABELS[scale],
        )

    map_data = (
        air.loc[air["aqi_scale"] == map_scale]
        .sort_values("measured_at_utc")
        .groupby("city", as_index=False)
        .tail(1)
        .dropna(subset=["lat", "lon"])
        .copy()
    )

    if map_data.empty:
        st.info("No geocoded readings are available for this AQI scale.")
    else:
        map_data["color"] = map_data.apply(
            lambda row: aqi_color(float(row["aqi_value"]), row["aqi_scale"]), axis=1
        )
        map_data["radius"] = 70000
        map_data["aqi_display"] = map_data["aqi_value"].map(
            lambda value: "Not available" if pd.isna(value) else f"{value:.1f}"
        )
        map_data["measured_at_label"] = map_data["measured_at_utc"].astype(str)
        map_data["scale_label"] = map_data["aqi_scale"].map(SCALE_LABELS)

        layer = pdk.Layer(
            "ScatterplotLayer",
            data=map_data,
            get_position="[lon, lat]",
            get_fill_color="color",
            get_radius="radius",
            radius_min_pixels=7,
            radius_max_pixels=45,
            stroked=True,
            get_line_color=[255, 255, 255],
            line_width_min_pixels=1,
            opacity=0.85,
            pickable=True,
            auto_highlight=True,
        )

        # The tooltip dictionary belongs to Deck.tooltip, not Deck.description.
        tooltip = {
            "html": (
                "<b>{city}, {country}</b><br/>"
                "AQI: <b>{aqi_display}</b><br/>"
                "{scale_label}<br/>"
                "Measured at: {measured_at_label} UTC"
            ),
            "style": {
                "backgroundColor": "#142d32",
                "color": "white",
                "padding": "12px 16px",
                "borderRadius": "10px",
                "fontSize": "13px",
            },
        }

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer],
                initial_view_state=pdk.ViewState(latitude=20, longitude=20, zoom=1.1),
                map_provider="carto",
                map_style="light",
                # pydeck accepts a dictionary here; its type annotation still says bool.
                tooltip=tooltip,  # pyright: ignore[reportArgumentType]
            ),
            height=420,
            width="stretch",
        )

    if map_scale == "openweather-1-5":
        legend_items = [
            ("1", "#2a9d8f"), ("2", "#e9c46a"), ("3", "#f4a261"),
            ("4", "#e76f51"), ("5", "#9d4edd"),
        ]
    else:
        legend_items = [
            ("0–50", "#2a9d8f"), ("51–100", "#e9c46a"), ("101–150", "#f4a261"),
            ("151–200", "#e76f51"), ("201–300", "#9d4edd"), ("Above 300", "#800026"),
        ]

    legend_html = "".join(
        f'<span><span class="legend-dot" style="background:{color}"></span>{label}</span>'
        for label, color in legend_items
    )
    st.markdown(f'<div class="map-legend">{legend_html}</div>', unsafe_allow_html=True)
    st.caption(f"{SCALE_LABELS[map_scale]}. Gray indicates a missing AQI value.")


left, right = st.columns(2, gap="small")

with left:
    with st.container(border=True):
        st.subheader("Pollutant trend")
        city_filter, pollutant_filter = st.columns(2)
        with city_filter:
            selected_city = st.selectbox("City", sorted(air["city"].unique()))
        with pollutant_filter:
            pollutant_label = st.selectbox("Pollutant", list(POLLUTANTS))

        pollutant_column = POLLUTANTS[pollutant_label]
        trend = air.loc[
            (air["city"] == selected_city) & air[pollutant_column].notna(),
            ["measured_at_utc", pollutant_column],
        ].sort_values("measured_at_utc")

        if trend.empty:
            st.info("No concentration measurement is available for this city and pollutant.")
        else:
            st.line_chart(
                trend, x="measured_at_utc", y=pollutant_column,
                color="#2a9d8f", height=360,
            )
        st.caption("OpenWeather concentrations in µg/m³. Measurement times are in UTC.")

with right:
    with st.container(border=True):
        st.subheader("City comparison")
        comparison_scale = st.selectbox(
            "Comparison AQI scale",
            options=list(SCALE_LABELS),
            format_func=lambda scale: SCALE_LABELS[scale],
        )
        comparison = (
            air.loc[air["aqi_scale"] == comparison_scale]
            .sort_values("measured_at_utc")
            .groupby("city", as_index=False)
            .tail(1)
            .sort_values("aqi_value", ascending=False)
        )

        # Horizontal bars keep city names readable without rotating the labels.
        comparison_chart = (
            alt.Chart(comparison)
            .mark_bar(color="#2a9d8f", cornerRadius=3)
            .encode(
                x=alt.X("aqi_value:Q", title="AQI"),
                y=alt.Y("city:N", sort="-x", title=None),
                tooltip=[
                    alt.Tooltip("city:N", title="City"),
                    alt.Tooltip("aqi_value:Q", title="AQI", format=".1f"),
                    alt.Tooltip("measured_at_utc:T", title="Measured at (UTC)"),
                ],
            )
            .properties(height=360)
            .configure_view(strokeWidth=0)
        )
        st.altair_chart(comparison_chart, width="stretch")
        st.caption(f"Latest available readings · {SCALE_LABELS[comparison_scale]}.")


# Two additional views, using the DataFrames already loaded above.
history_column, coverage_column = st.columns([1.5, 1], gap="small")

with history_column:
    with st.container(border=True):
        st.subheader("Daily PM2.5 patterns")
        st.caption("Compare cities across dates. Darker cells indicate higher concentrations.")

        # Use the daily mart as-is; WAQI does not provide PM2.5 mass concentrations here.
        daily_pm25 = daily.loc[
            (daily["source"] == "openweather") & daily["average_pm25_ugm3"].notna()
        ].copy()

        if daily_pm25.empty:
            st.info("No daily PM2.5 concentrations are available yet.")
        else:
            # Ordinal dates give each day one equally wide column in the heatmap.
            daily_pm25["date_label"] = pd.to_datetime(
                daily_pm25["measurement_date"]
            ).dt.strftime("%Y-%m-%d")

            heatmap = (
                alt.Chart(daily_pm25)
                .mark_rect(cornerRadius=2)
                .encode(
                    x=alt.X("date_label:O", title=None, axis=alt.Axis(labelAngle=-35)),
                    y=alt.Y("city:N", title=None, sort="ascending"),
                    color=alt.Color(
                        "average_pm25_ugm3:Q",
                        title="PM2.5 (µg/m³)",
                        scale=alt.Scale(scheme="yelloworangered"),
                        legend=alt.Legend(orient="bottom"),
                    ),
                    tooltip=[
                        alt.Tooltip("city:N", title="City"),
                        alt.Tooltip("date_label:O", title="Date"),
                        alt.Tooltip("average_pm25_ugm3:Q", title="PM2.5 (µg/m³)", format=".1f"),
                        alt.Tooltip("measurement_hours:Q", title="Available hourly records", format=".0f"),
                    ],
                )
                .properties(height=380)
                .configure_view(strokeWidth=0)
            )
            st.altair_chart(heatmap, width="stretch")
        st.caption(
            "Daily means use available hourly readings, which may cover fewer than 24 hours. "
            "Measurement dates are UTC; blank cells indicate missing daily values."
        )

with coverage_column:
    with st.container(border=True):
        st.subheader("Station coverage")
        st.caption("Distinct OpenAQ stations returned for each queried city.")

        # Count station IDs, not rows: repeated registry records must not inflate coverage.
        coverage = stations.groupby("query_city", as_index=False).agg(
            station_count=("station_id", "nunique")
        )

        if coverage.empty:
            st.info("No station metadata is available in this snapshot.")
        else:
            coverage_chart = (
                alt.Chart(coverage)
                .mark_bar(color="#669bbc", cornerRadius=3)
                .encode(
                    x=alt.X("station_count:Q", title="Distinct stations", axis=alt.Axis(tickMinStep=1)),
                    y=alt.Y("query_city:N", title=None, sort="-x"),
                    tooltip=[
                        alt.Tooltip("query_city:N", title="Query city"),
                        alt.Tooltip("station_count:Q", title="Distinct stations", format=".0f"),
                    ],
                )
                .properties(height=380)
                .configure_view(strokeWidth=0)
            )
            st.altair_chart(coverage_chart, width="stretch")
        st.caption(
            "Coverage reflects the configured API searches, not a complete city inventory. "
            "Station presence does not guarantee a recent measurement."
        )


with st.container(border=True):
    st.subheader("PM2.5 alerts")
    st.caption("Inspect all hourly readings in this snapshot above your selected threshold.")
    threshold = st.slider("Alert threshold (µg/m³)", min_value=0, max_value=250, value=35)
    alerts = (
        air.loc[air["pm25_ugm3"].notna() & (air["pm25_ugm3"] > threshold)]
        .sort_values("pm25_ugm3", ascending=False)
        [["city", "pm25_ugm3", "pm25_category", "measured_at_utc"]]
    )
    if alerts.empty:
        st.success(f"No available readings exceed {threshold} µg/m³ in this snapshot.")
    else:
        st.dataframe(
            alerts,
            width="stretch",
            hide_index=True,
            column_config={
                "city": st.column_config.TextColumn("City"),
                "pm25_ugm3": st.column_config.NumberColumn("PM2.5 (µg/m³)", format="%.1f"),
                "pm25_category": st.column_config.TextColumn("PM2.5 band"),
                "measured_at_utc": st.column_config.DatetimeColumn(
                    "Measured at (UTC)", format="YYYY-MM-DD HH:mm"
                ),
            },
        )

st.caption(
    "OpenWeather AQI: 1–5 · WAQI US EPA AQI: 0–500. "
    "PM2.5 categories are descriptive bands, not a regulatory 24-hour AQI."
)
