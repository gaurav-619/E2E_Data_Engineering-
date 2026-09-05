import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import os

# --- PAGE CONFIGURATION ---
st.set_page_config(
    page_title="Indian Agriculture & Environment Intelligence", 
    page_icon="🌾", 
    layout="wide",
    initial_sidebar_state="expanded"
)

# --- CUSTOM CSS ---
st.markdown("""
<style>
    .st-emotion-cache-1y4p8pa { padding-top: 2rem; }
    
    .metric-card {
        background: linear-gradient(145deg, #1e293b, #0f172a);
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 20px;
        box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1);
        text-align: center;
        height: 100%;
        color: #f8fafc;
        transition: transform 0.2s ease-in-out;
    }
    .metric-card:hover { transform: translateY(-5px); }
    .metric-value {
        font-size: 32px;
        font-weight: 800;
        background: -webkit-linear-gradient(45deg, #34d399, #3b82f6);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        margin: 10px 0;
    }
    .metric-label { font-size: 13px; text-transform: uppercase; letter-spacing: 1px; color: #94a3b8; }
    .metric-subtext { font-size: 13px; color: #cbd5e1; margin-top: 10px; text-align: left; }
    .context-box {
        background-color: rgba(59, 130, 246, 0.1);
        border-left: 4px solid #3b82f6;
        padding: 16px;
        border-radius: 4px;
        margin-bottom: 24px;
        color: inherit;
    }
    .alert-box-danger {
        background-color: rgba(239, 68, 68, 0.1);
        border-left: 4px solid #ef4444;
        padding: 16px; border-radius: 4px; margin-bottom: 10px;
    }
    .stSlider > div > div > div > div { background-color: #34d399; }
</style>
""", unsafe_allow_html=True)

# --- HELPER FUNCTIONS ---
@st.cache_resource
def init_connection():
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5433")
    return psycopg2.connect(dbname="crop_weather_ds", user="admin", password="adminpassword", host=host, port=port)

@st.cache_data(ttl=300, show_spinner=False)
def get_data(query):
    try:
        conn = init_connection()
        return pd.read_sql_query(query, conn)
    except Exception as e:
        st.error(f"Database error: {e}")
        return pd.DataFrame()

# --- FETCH DATA MARTS ---
hotspot_df = get_data("SELECT * FROM public_marts.mart_investment_hotspot")
pollution_df = get_data("SELECT * FROM public_marts.mart_pollution_trend")
diversity_df = get_data("SELECT * FROM public_marts.mart_crop_diversity")

# New Data Sources for Deep Dives
ts_df = get_data("SELECT state_name, year, SUM(production_metric_tons)/NULLIF(SUM(area_hectares), 0) as weighted_overall_yield, AVG(annual_rainfall_mm) as total_annual_precipitation_mm FROM public_marts.fct_crop_production WHERE crop_name != 'Coconut' GROUP BY state_name, year")
crop_breakdown_df = get_data("SELECT state_name, crop_name, SUM(production_metric_tons) as total_prod FROM public_marts.fct_crop_production WHERE crop_name != 'Coconut' GROUP BY state_name, crop_name")
live_aqi_df = get_data("SELECT * FROM public_marts.mart_live_aqi_monitor")

if hotspot_df.empty:
    st.error("⚠️ Failed to load Data Marts. Ensure `dbt run` completed.")
    st.stop()

# --- SIDEBAR NAVIGATION ---
st.sidebar.title("Navigation")
view_mode = st.sidebar.radio(
    "",
    [
        "📖 Executive Summary", 
        "📈 Investment Strategy", 
        "🏛️ Policy & Governance",
        "🔍 State Deep Dive",
        "📡 Real-Time AQI Monitor"
    ]
)
st.sidebar.markdown("---")
st.sidebar.caption("Data Sources: Govt of India, CPCB, Meteostat, OpenWeatherMap.")

# ==========================================
# 📖 EXECUTIVE SUMMARY
# ==========================================
if view_mode == "📖 Executive Summary":
    st.title("🌾 Agricultural & Environmental Intelligence")
    st.markdown("""
    <div class="context-box">
        <strong>The Missing Link in Agriculture:</strong> Traditional analysis isolates crop yields. This platform bridges the gap by combining 20 years of production data with historical weather and air quality indices to identify holistic environmental risks.
    </div>
    """, unsafe_allow_html=True)
    
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("🎯 For Investors")
        st.markdown("""
        * **Dynamic Hotspot Finder:** Adjust weights to re-rank states instantly.
        * **Filter by Crop:** Only evaluate states that grow your target commodity.
        """)
    with col2:
        st.subheader("🏛️ For Policymakers")
        st.markdown("""
        * **Trend Accountability:** True pre-COVID pollution trends (excluding 2020 lockdowns).
        * **Live Monitoring:** Real-time anomaly detection vs historical baselines.
        """)
        
    st.divider()
    kf_col1, kf_col2, kf_col3 = st.columns(3)
    with kf_col1:
        top_overall = hotspot_df.sort_values('composite_investment_score', ascending=False).iloc[0]
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Most Balanced State</div>
            <div class="metric-value">{top_overall['state_name']}</div>
            <div class="metric-subtext">Highest composite score: Diverse crops, consistent rainfall, clean air.</div>
        </div>
        """, unsafe_allow_html=True)
    with kf_col2:
        worst_monoculture = diversity_df.sort_values('avg_diversity_index', ascending=True).iloc[0]
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Highest Monoculture Risk</div>
            <div class="metric-value">{worst_monoculture['state_name']}</div>
            <div class="metric-subtext">Vulnerable: {worst_monoculture['typical_dominant_crop']} accounts for {worst_monoculture['typical_dominant_crop_share_pct']}% of output.</div>
        </div>
        """, unsafe_allow_html=True)
    with kf_col3:
        fastest_improving = pollution_df.sort_values('avg_annual_aqi_change', ascending=True).iloc[0]
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Fastest AQI Improvement</div>
            <div class="metric-value">{fastest_improving['state_name']}</div>
            <div class="metric-subtext">Reduced AQI by {abs(fastest_improving['avg_annual_aqi_change']):.1f} pts/yr (Pre-COVID trend).</div>
        </div>
        """, unsafe_allow_html=True)

# ==========================================
# 📈 INVESTMENT STRATEGY
# ==========================================
elif view_mode == "📈 Investment Strategy":
    st.title("📈 Investment Hotspot Finder")
    st.markdown("Adjust priorities to instantly re-rank states based on percentile scoring.")
    
    # Crop Filter
    all_crops = ["All Crops"] + sorted(list(crop_breakdown_df['crop_name'].unique()))
    selected_crop = st.selectbox("Target Commodity (Filter states by crop):", all_crops)
    
    filtered_hotspots = hotspot_df.copy()
    if selected_crop != "All Crops":
        # Get list of states that produce this crop
        producing_states = crop_breakdown_df[crop_breakdown_df['crop_name'] == selected_crop]['state_name'].unique()
        filtered_hotspots = filtered_hotspots[filtered_hotspots['state_name'].isin(producing_states)]
        st.info(f"Filtered to {len(filtered_hotspots)} states that produce {selected_crop}.")

    # --- SLIDERS ---
    st.markdown("#### 🎛️ Strategy Weights")
    col1, col2, col3, col4 = st.columns(4)
    with col1: w_yield = st.slider("Yield (MT/ha)", 0, 100, 30)
    with col2: w_div = st.slider("Crop Diversity", 0, 100, 25)
    with col3: w_rain = st.slider("Rainfall Consistency", 0, 100, 20)
    with col4: w_aqi = st.slider("Air Quality", 0, 100, 25)
        
    total_weight = w_yield + w_div + w_rain + w_aqi
    if total_weight == 0:
        st.warning("Please assign weight to calculate scores.")
        st.stop()
        
    rw_yield, rw_div, rw_rain, rw_aqi = w_yield/total_weight, w_div/total_weight, w_rain/total_weight, w_aqi/total_weight

    def calculate_custom_score(row):
        # Strict Evaluation
        if rw_aqi > 0 and pd.isna(row['aqi_score']): return pd.NA
        score = (row['yield_score']*rw_yield) + (row['diversity_score']*rw_div) + (row['rainfall_score']*rw_rain)
        if rw_aqi > 0: score += (row['aqi_score']*rw_aqi)
        return round(score, 1)

    filtered_hotspots['custom_score'] = filtered_hotspots.apply(calculate_custom_score, axis=1)
    ranked_df = filtered_hotspots.sort_values('custom_score', ascending=False, na_position='last').reset_index(drop=True)
    
    st.divider()
    st.subheader("🏆 Top Recommendations")
    top3 = ranked_df.head(3)
    cols = st.columns(3)
    for i in range(len(top3)):
        with cols[i]:
            state = top3.iloc[i]
            if pd.isna(state['custom_score']): continue
            aqi_text = f"{state['pre_covid_avg_aqi']:.0f}" if pd.notna(state['pre_covid_avg_aqi']) else 'N/A'
            st.markdown(f"""
            <div class="metric-card">
                <div class="metric-label">Rank #{i+1}</div>
                <div class="metric-value">{state['state_name']}</div>
                <div style="font-size: 24px; color: #34d399; font-weight: bold;">{state['custom_score']} / 100</div>
                <div class="metric-subtext">
                    • <b>Yield:</b> {state['avg_grain_yield_mt_per_ha']:.2f} MT/ha<br>
                    • <b>Rainfall:</b> {state['avg_annual_precipitation_mm']:.0f} mm/yr<br>
                    • <b>AQI:</b> {aqi_text}
                </div>
            </div>
            """, unsafe_allow_html=True)
            
    st.subheader("📊 Detailed Rankings")
    display_df = ranked_df[['state_name', 'custom_score', 'yield_score', 'diversity_score', 'rainfall_score', 'aqi_score', 'avg_grain_yield_mt_per_ha']].copy()
    display_df.columns = ['State', 'Score', 'Yield Rank', 'Diversity Rank', 'Rainfall Rank', 'AQI Rank', 'Yield (MT/ha)']
    st.dataframe(display_df.style.background_gradient(subset=['Score'], cmap='Greens').format(precision=1), use_container_width=True, height=350)

# ==========================================
# 🏛️ POLICY & GOVERNANCE VIEW
# ==========================================
elif view_mode == "🏛️ Policy & Governance":
    st.title("🏛️ Policy & Governance Dashboard")
    
    st.subheader("💨 Pre-COVID Air Quality Trends")
    st.markdown("*Note: 2020 lockdown data is excluded to reveal true policy trajectory. Negative changes indicate improving air quality.*")
    poll_chart_df = pollution_df.dropna(subset=['avg_annual_aqi_change']).sort_values('avg_annual_aqi_change')
    fig_aqi = px.bar(poll_chart_df, x='avg_annual_aqi_change', y='state_name', orientation='h', color='aqi_change_sentiment', color_discrete_map={'improving': '#34d399', 'worsening': '#f87171', 'stable': '#94a3b8'}, height=400)
    fig_aqi.add_vline(x=0, line_width=2, line_dash="dash", line_color="rgba(255,255,255,0.5)")
    fig_aqi.update_layout(plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)')
    st.plotly_chart(fig_aqi, use_container_width=True)
    
    st.divider()
    st.subheader("🌾 Monoculture Risk (HHI)")
    fig_div = px.scatter(diversity_df, x='avg_diversity_index', y='typical_dominant_crop_share_pct', color='diversity_category', size='avg_crop_count', hover_name='state_name', hover_data=['typical_dominant_crop'], color_discrete_map={'Highly Diverse': '#34d399', 'Moderately Diverse': '#fbbf24', 'Low Diversity': '#f97316', 'Monoculture Risk': '#ef4444'}, height=450)
    fig_div.update_yaxes(autorange="reversed")
    fig_div.update_layout(plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)')
    st.plotly_chart(fig_div, use_container_width=True)
    
    st.divider()
    st.subheader("📡 Historical Data Gaps")
    missing_aqi = pollution_df[pollution_df['data_coverage_note'] != 'Adequate Coverage']
    if not missing_aqi.empty:
        st.warning(f"🚨 **{len(missing_aqi)} States** lack sufficient historical AQI data in this specific dataset. Trend analysis for these states cannot be confidently established.")
        cols = st.columns(4)
        for idx, row in missing_aqi.iterrows(): cols[idx % 4].markdown(f"- {row['state_name']}")
    else:
        st.success("All analyzed states have adequate historical data coverage.")

# ==========================================
# 🔍 STATE DEEP DIVE
# ==========================================
elif view_mode == "🔍 State Deep Dive":
    st.title("🔍 State Analytical Deep Dive")
    st.markdown("Investigate specific crop breakdowns and historical 1997-2020 trends for individual states.")
    
    state_choice = st.selectbox("Select State to Investigate:", sorted(ts_df['state_name'].dropna().unique()))
    
    st.divider()
    
    col1, col2 = st.columns([1, 2])
    with col1:
        st.subheader("🌾 Crop Portfolio")
        state_crops = crop_breakdown_df[crop_breakdown_df['state_name'] == state_choice].sort_values('total_prod', ascending=False)
        
        if not state_crops.empty:
            # Group tail end into "Other" for clean pie chart
            top_n = 6
            if len(state_crops) > top_n:
                top_crops = state_crops.head(top_n)
                other_sum = state_crops.iloc[top_n:]['total_prod'].sum()
                other_row = pd.DataFrame([{'state_name': state_choice, 'crop_name': 'Other', 'total_prod': other_sum}])
                state_crops = pd.concat([top_crops, other_row])
                
            fig_pie = px.pie(state_crops, values='total_prod', names='crop_name', hole=0.4, color_discrete_sequence=px.colors.qualitative.Pastel)
            fig_pie.update_layout(plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)', showlegend=True, legend=dict(orientation="h", yanchor="bottom", y=-0.2, xanchor="center", x=0.5))
            st.plotly_chart(fig_pie, use_container_width=True)
        else:
            st.warning("No crop data available for this state.")
            
    with col2:
        st.subheader("📈 20-Year Historical Trends")
        state_ts = ts_df[ts_df['state_name'] == state_choice].sort_values('year')
        
        if not state_ts.empty:
            fig_line = go.Figure()
            # Yield Axis
            fig_line.add_trace(go.Scatter(x=state_ts['year'], y=state_ts['weighted_overall_yield'], name="Yield Index", mode='lines+markers', line=dict(color='#3b82f6', width=3)))
            # Precipitation Axis
            fig_line.add_trace(go.Scatter(x=state_ts['year'], y=state_ts['total_annual_precipitation_mm'], name="Rainfall (mm)", yaxis="y2", mode='lines', line=dict(color='#34d399', width=2, dash='dot')))
            
            fig_line.update_layout(
                plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)',
                yaxis=dict(title="Yield Index", title_font=dict(color="#3b82f6"), tickfont=dict(color="#3b82f6")),
                yaxis2=dict(title="Rainfall (mm)", title_font=dict(color="#34d399"), tickfont=dict(color="#34d399"), anchor="x", overlaying="y", side="right"),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
            )
            st.plotly_chart(fig_line, use_container_width=True)
        else:
            st.warning("No historical trend data available.")

# ==========================================
# 📡 REAL-TIME AQI MONITOR
# ==========================================
elif view_mode == "📡 Real-Time AQI Monitor":
    st.title("📡 Live Pollution Anomaly Detection")
    st.markdown("Comparing real-time API data against the 2015-2019 historical baseline for each state to detect acute environmental spikes.")
    
    st.info("💡 **How it works:** We fetch live PM2.5 levels via the OpenWeatherMap API and join it with our Data Warehouse baseline. Variance > +25% triggers an anomaly warning.")
    
    if not live_aqi_df.empty:
        # Show Alerts
        anomalies = live_aqi_df[live_aqi_df['live_pollution_status'] == 'Warning: High Anomaly']
        if not anomalies.empty:
            st.markdown("### 🚨 Active Anomalies Detected")
            cols = st.columns(3)
            for idx, row in anomalies.iterrows():
                with cols[idx % 3]:
                    st.markdown(f"""
                    <div class="alert-box-danger">
                        <strong>{row['state_name']}</strong><br>
                        Live PM2.5: {row['live_pm2_5']:.1f} <br>
                        Baseline: {row['historical_avg_pm2_5']:.1f} <br>
                        <span style="color: #ef4444; font-weight: bold;">Variance: +{row['pm2_5_variance_from_baseline']:.1f}%</span>
                    </div>
                    """, unsafe_allow_html=True)
                    
        st.divider()
        st.markdown("### 📊 Live Sensor Feed vs Baseline")
        display_live = live_aqi_df[['state_name', 'live_pm2_5', 'historical_avg_pm2_5', 'pm2_5_variance_from_baseline', 'live_pollution_status', 'latest_live_reading_at']].copy()
        display_live.columns = ['State', 'Live PM2.5', 'Historical PM2.5', 'Variance (%)', 'Status', 'Last Synced']
        
        def color_status(val):
            color = '#ef4444' if val == 'Warning: High Anomaly' else '#34d399' if val == 'Below Baseline' else '#f59e0b'
            return f'color: {color}; font-weight: bold;'
            
        st.dataframe(display_live.style.applymap(color_status, subset=['Status']).format({'Variance (%)': "{:+.1f}%", 'Live PM2.5': "{:.1f}", 'Historical PM2.5': "{:.1f}"}), use_container_width=True, height=500)
    else:
        st.warning("Live AQI data is currently unavailable or pipeline is not actively syncing.")
