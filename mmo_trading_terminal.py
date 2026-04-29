import streamlit as st
import pandas as pd
import time
import plotly.express as px
from azure.cosmos import CosmosClient
import os
from dotenv import load_dotenv


# Load the hidden keys from the .env file
load_dotenv()

# --- CONFIGURATION ---
STORAGE_ACCOUNT = os.getenv("STORAGE_ACCOUNT")
STORAGE_KEY = os.getenv("STORAGE_KEY")
COSMOS_URI = os.getenv("COSMOS_URI")
COSMOS_KEY = os.getenv("COSMOS_KEY")

st.set_page_config(page_title="Deep Space Exchange", page_icon="🛰️", layout="wide")

# --- SCI-FI CSS INJECTION ---
st.markdown("""
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Share+Tech+Mono&display=swap');
    
    html, body, [class*="css"] { font-family: 'Share Tech Mono', monospace !important; }
    .stApp { background-color: #050810; color: #00ffcc; }
    
    /* Hide Streamlit Default UI */
    #MainMenu {visibility: hidden;}
    header {visibility: hidden;}
    footer {visibility: hidden;}
    .stDeployButton {display:none;}
    [data-testid="stStatusWidget"] {visibility: hidden;}
    
    /* Neon Glow Effects */
    h1, h2, h3 { text-shadow: 0px 0px 10px rgba(0, 255, 204, 0.5); border-bottom: 1px solid rgba(0,255,204,0.2); padding-bottom: 5px; }
    [data-testid="stMetricValue"] {
        color: #ff007f !important;
        text-shadow: 0px 0px 10px rgba(255, 0, 127, 0.8);
        font-size: 2.2rem;
    }
    [data-testid="stMetricLabel"] { color: #00ffcc !important; opacity: 0.9; }
    .stDataFrame { border: 1px solid #00ffcc; box-shadow: 0px 0px 15px rgba(0, 255, 204, 0.2); }
    
    div[data-testid="stAlert"] {
        background-color: rgba(0, 255, 204, 0.1);
        border: 1px solid #00ffcc;
        color: #00ffcc;
    }
    </style>
""", unsafe_allow_html=True)

# --- DATABASE CONNECTION ---
@st.cache_resource
def get_cosmos_client():
    client = CosmosClient(COSMOS_URI, credential=COSMOS_KEY)
    database = client.get_database_client("MMO_State")
    return database.get_container_client("MarketPrices")

container = get_cosmos_client()

if 'price_history' not in st.session_state:
    st.session_state.price_history = pd.DataFrame(columns=['timestamp', 'commodity', 'price', 'v_actual', 'star_system'])

# --- 1. FETCH LIVE DATA ---
try:
    items = list(container.query_items(
        query="SELECT c.star_system, c.commodity, c.price, c.v_actual FROM c",
        enable_cross_partition_query=True
    ))
    df_current = pd.DataFrame(items)
except Exception as e:
    st.error(f"⚠️ UPLINK SEVERED. RE-ESTABLISHING CONNECTION... ({e})")
    time.sleep(2)
    st.rerun()

# --- UI SIDEBAR CONTROLS ---
st.sidebar.markdown("<h2 style='color: #ff007f; border:none;'>🪐 COMMAND TERMINAL</h2>", unsafe_allow_html=True)
st.sidebar.divider()
refresh_rate = st.sidebar.slider("⏱️ Polling Frequency (sec)", 2, 15, 4)

if not df_current.empty:
    active_systems = df_current['star_system'].unique().tolist()
else:
    active_systems = []

selected_systems = st.sidebar.multiselect(
    "📡 Isolate Star Systems:", 
    options=active_systems,
    default=active_systems,
    help="Select exactly two systems to activate the Arbitrage Engine."
)

st.sidebar.divider()
st.sidebar.caption("🟢 SYS-STATUS: ONLINE")
st.sidebar.caption("🔒 ENCRYPTION: LEVEL 4")

# --- MAIN DASHBOARD UI ---
st.markdown("<h1 style='text-align: center; border:none;'>🛰️ GALACTIC TRADE NETWORK</h1>", unsafe_allow_html=True)
st.markdown("<p style='text-align: center; opacity: 0.7;'>LIVE SUB-SPACE TELEMETRY // AUTHORIZED PERSONNEL ONLY</p>", unsafe_allow_html=True)
st.markdown("<br>", unsafe_allow_html=True)

if not df_current.empty:
    # Format and Append to Local History
    df_current['timestamp'] = pd.Timestamp.now()
    st.session_state.price_history = pd.concat([st.session_state.price_history, df_current]).tail(2000)
    
    # Filter by chosen systems
    display_df = df_current[df_current['star_system'].isin(selected_systems)]
    hist_df = st.session_state.price_history[st.session_state.price_history['star_system'].isin(selected_systems)]

    # --- TOP ROW: LIVE TICKERS ---
    st.markdown("### 📡 LIVE ASSET VALUATIONS")
    metrics_cols = st.columns(4)
    for i, row in display_df.iterrows():
        label = f"📦 {row['commodity']} ({row['star_system']})"
        metrics_cols[i % 4].metric(label=label, value=f"₡ {row['price']:.2f}", delta=f"Vol: {row['v_actual']}u")

    st.markdown("<br>", unsafe_allow_html=True)

    # --- THE ARBITRAGE ENGINE ---
    if len(selected_systems) == 2:
        st.markdown(f"### 🚀 HYPER-LANE ARBITRAGE: {selected_systems[0]} ↔ {selected_systems[1]}")
        sys_a, sys_b = selected_systems[0], selected_systems[1]
        
        df_a = display_df[display_df['star_system'] == sys_a][['commodity', 'price']].rename(columns={'price': f'price_a'})
        df_b = display_df[display_df['star_system'] == sys_b][['commodity', 'price']].rename(columns={'price': f'price_b'})
        arb_df = pd.merge(df_a, df_b, on='commodity', how='inner')
        
        if not arb_df.empty:
            arb_df['margin'] = arb_df['price_a'] - arb_df['price_b']
            arb_df['abs_margin'] = arb_df['margin'].abs()
            arb_df = arb_df.sort_values(by='abs_margin', ascending=False)
            
            num_routes = min(len(arb_df), 6)
            for row_idx in range(0, num_routes, 3):
                cols = st.columns(3)
                batch = arb_df.iloc[row_idx:row_idx+3].reset_index()
                for i, row in batch.iterrows():
                    item = row['commodity']
                    if row['margin'] > 0:
                        action = f"**BUY:** 🪐 {sys_b} (₡{row['price_b']:.2f})\n\n**SELL:** 🪐 {sys_a} (₡{row['price_a']:.2f})"
                        profit = row['margin']
                    else:
                        action = f"**BUY:** 🪐 {sys_a} (₡{row['price_a']:.2f})\n\n**SELL:** 🪐 {sys_b} (₡{row['price_b']:.2f})"
                        profit = abs(row['margin'])
                    with cols[i]:
                        st.success(f"**📦 {item}**\n\n{action}\n\n**Est. Profit: ₡{profit:.2f} / unit**", icon="💰")
        else:
            st.caption("No overlapping commodities detected for hyper-lane trading.")
        st.markdown("<br>", unsafe_allow_html=True)

    # --- MIDDLE ROW: SECTOR AVERAGES & ORDER BOOK ---
    col1, col2 = st.columns([1, 1])
    
    with col1:
        st.markdown("### 📊 ISOLATED SECTOR AVERAGES")
        # Calculate the average price of each commodity across the selected systems
        avg_df = display_df.groupby('commodity')['price'].mean().reset_index()
        avg_df = avg_df.sort_values('price', ascending=True)
        
        if not avg_df.empty:
            # Create a neon horizontal bar chart
            fig_bar = px.bar(avg_df, x='price', y='commodity', orientation='h', text='price')
            fig_bar.update_traces(texttemplate='₡ %{text:.2f}', textposition='outside', marker_color='#ff007f')
            fig_bar.update_layout(
                plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)',
                font_color="#00ffcc", font_family="Share Tech Mono",
                margin=dict(l=0, r=40, t=10, b=0), xaxis_title="Average Credit Value (₡)", yaxis_title=""
            )
            fig_bar.update_xaxes(showgrid=True, gridcolor='#1a2436')
            st.plotly_chart(fig_bar, use_container_width=True)

    with col2:
        st.markdown("### 🗄️ DECENTRALIZED ORDER BOOK")
        st.dataframe(
            display_df[['star_system', 'commodity', 'price', 'v_actual']], 
            use_container_width=True, hide_index=True, height=250
        )

    st.markdown("<br>", unsafe_allow_html=True)

    # --- BOTTOM ROW: ISOLATED TELEMETRY SCANNERS (THE FIX) ---
    st.markdown("### 📈 INDIVIDUAL COMMODITY SCANNERS")
    st.caption("Sub-space frequencies isolated to prevent Y-Axis compression.")
    
    # Get all unique commodities currently active
    unique_commodities = display_df['commodity'].unique()
    
    # Create a dynamic 2-column grid
    chart_cols = st.columns(2)
    
    for idx, comm in enumerate(unique_commodities):
        # Isolate the history for JUST this specific commodity
        comm_data = hist_df[hist_df['commodity'] == comm]
        
        # Draw a specific chart for it
        fig_line = px.line(comm_data, x='timestamp', y='price', color='star_system', 
                           color_discrete_sequence=px.colors.qualitative.Set1,
                           title=f"/// {comm.upper()} FLUCTUATION ///")
        
        fig_line.update_layout(
            plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)',
            font_color="#00ffcc", font_family="Share Tech Mono",
            legend_title_text='System', margin=dict(l=0, r=0, t=40, b=0)
        )
        # Independent Y-Axis Auto-scaling is now unlocked!
        fig_line.update_yaxes(title_text="Credits (₡)", autorange=True, showgrid=True, gridcolor='#1a2436')
        fig_line.update_xaxes(title_text="", showgrid=False)
        
        # Place it in alternating columns
        chart_cols[idx % 2].plotly_chart(fig_line, use_container_width=True)

# --- REFRESH LOOP ---
time.sleep(refresh_rate)
st.rerun()