import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px
import plotly.graph_objects as go
import json
import os

# Page config
st.set_page_config(
    page_title="Supply Chain Intelligence Platform",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Load custom CSS
def load_css():
    css_file = os.path.join(os.path.dirname(__file__), "styles.css")
    if os.path.exists(css_file):
        with open(css_file, "r") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)
    else:
        st.warning("Custom styles.css not found.")

load_css()

# Database connection details
DB_PARAMS = {
    "host": "127.0.0.1",
    "port": 5433,
    "database": "supply_chain_db",
    "user": "postgres"
}

# Run query helper
def run_query(query, params=None):
    try:
        conn = psycopg2.connect(**DB_PARAMS)
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Database Error: {e}")
        return pd.DataFrame()

# Check database schema state
def check_db_ready():
    query = """
        SELECT EXISTS (
            SELECT FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name = 'factorders'
        );
    """
    df = run_query(query)
    if not df.empty and df.iloc[0, 0]:
        # Check if there is data
        count_df = run_query("SELECT COUNT(*) as cnt FROM FactOrders")
        if not count_df.empty and count_df.iloc[0, 0] > 0:
            return True
    return False

# Load quality report JSON
def load_quality_report():
    report_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "reports", "data_quality_report.json"))
    if os.path.exists(report_path):
        try:
            with open(report_path, "r") as f:
                return json.load(f)
        except Exception as e:
            st.error(f"Error reading report: {e}")
    return None

# Sidebar Filters & Navigation
st.sidebar.markdown("<h2 style='text-align: center; color: #ffffff; margin-bottom: 20px;'>Supply Chain Intelligence</h2>", unsafe_allow_html=True)

# Navigation
page = st.sidebar.radio(
    "Select Dashboard View",
    ["📊 Executive Overview", "🚚 Supply Chain & Logistics", "📦 Product & Customer", "🛡️ Data Governance"]
)

st.sidebar.markdown("<hr style='border-color: rgba(255,255,255,0.05);'>", unsafe_allow_html=True)
st.sidebar.markdown("<h3 style='color: #9ca3af;'>Interactive Filters</h3>", unsafe_allow_html=True)

# Fetch filter lists if DB is ready
db_ready = check_db_ready()

if db_ready:
    # Fetch distinct filter values
    years_df = run_query("SELECT DISTINCT year FROM DimDate WHERE year IS NOT NULL ORDER BY year DESC")
    markets_df = run_query("SELECT DISTINCT market_name FROM DimMarket WHERE market_name IS NOT NULL ORDER BY market_name")
    regions_df = run_query("SELECT DISTINCT order_region FROM DimMarket WHERE order_region IS NOT NULL ORDER BY order_region")
    
    years = ["All"] + [str(y) for y in years_df['year']]
    markets = ["All"] + list(markets_df['market_name'])
    regions = ["All"] + list(regions_df['order_region'])
    
    selected_year = st.sidebar.selectbox("Filter by Year", years)
    selected_market = st.sidebar.selectbox("Filter by Market", markets)
    selected_region = st.sidebar.selectbox("Filter by Order Region", regions)
    
    # Construct WHERE clause
    where_clauses = []
    if selected_year != "All":
        where_clauses.append(f"d.year = {selected_year}")
    if selected_market != "All":
        where_clauses.append(f"m.market_name = '{selected_market}'")
    if selected_region != "All":
        where_clauses.append(f"m.order_region = '{selected_region}'")
        
    where_sql = ""
    if where_clauses:
        where_sql = "WHERE " + " AND ".join(where_clauses)
else:
    st.sidebar.warning("Database not loaded yet. Filters are disabled.")
    selected_year = "All"
    selected_market = "All"
    selected_region = "All"
    where_sql = ""

# Shared Plotly Dark Theme Styles
def apply_chart_style(fig):
    fig.update_layout(
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font=dict(color='#d1d5db', family="'Plus Jakarta Sans', sans-serif"),
        title=dict(font=dict(size=16, color='#ffffff', family="'Outfit', sans-serif")),
        legend=dict(font=dict(size=11), bgcolor='rgba(17,24,39,0.5)'),
        margin=dict(t=50, b=20, l=20, r=20),
        xaxis=dict(gridcolor='rgba(255,255,255,0.05)', zeroline=False),
        yaxis=dict(gridcolor='rgba(255,255,255,0.05)', zeroline=False)
    )
    return fig

# Main Content
if not db_ready:
    st.markdown("<h1 style='text-align: center; margin-top: 100px; color: #ff9900;'>Supply Chain Intelligence Platform</h1>", unsafe_allow_html=True)
    st.markdown("<h3 style='text-align: center; color: #9ca3af;'>The local database server is active, but the star schema is currently empty.</h3>", unsafe_allow_html=True)
    
    # Check if ETL pipeline task is running
    st.info("The PySpark ETL pipeline is currently executing in the background to analyze raw data, build partitions, and populate the PostgreSQL data warehouse tables. This message will auto-clear once loading completes.")
    
    if st.button("🔄 Check Database Connection & Refresh"):
        st.rerun()
else:
    # ----------------------------------------------------
    # VIEW: Executive Overview
    # ----------------------------------------------------
    if page == "📊 Executive Overview":
        st.markdown("<h1 style='margin-bottom: 5px;'>Executive Performance Overview</h1>", unsafe_allow_html=True)
        st.markdown("<p style='color: #9ca3af;'>High-level KPI dashboards showing sales growth, order statuses, and geographical distributions.</p>", unsafe_allow_html=True)
        
        # 1. Fetch KPI Metrics
        kpi_query = f"""
            SELECT 
                SUM(f.sales) as gross_sales,
                SUM(f.revenue) as net_revenue,
                SUM(f.profit) as total_profit,
                COUNT(DISTINCT f.order_id) as total_orders
            FROM FactOrders f
            LEFT JOIN DimDate d ON f.order_date_key = d.date_key
            LEFT JOIN DimMarket m ON f.market_key = m.market_key
            {where_sql}
        """
        kpi_df = run_query(kpi_query)
        
        if not kpi_df.empty:
            gross = kpi_df.iloc[0]['gross_sales'] or 0
            revenue = kpi_df.iloc[0]['net_revenue'] or 0
            profit = kpi_df.iloc[0]['total_profit'] or 0
            orders = kpi_df.iloc[0]['total_orders'] or 0
            margin = (profit / revenue) * 100 if revenue > 0 else 0
            
            # Display KPIs inside glassmorphic cards
            col1, col2, col3, col4, col5 = st.columns(5)
            
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Gross Sales</div>
                    <div class="metric-value">${gross:,.0f}</div>
                    <div class="metric-trend trend-neutral">Total order sales volume</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Net Revenue</div>
                    <div class="metric-value">${revenue:,.0f}</div>
                    <div class="metric-trend trend-up">↑ Net customer sales</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col3:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Total Profit</div>
                    <div class="metric-value">${profit:,.0f}</div>
                    <div class="metric-trend {'trend-up' if profit >= 0 else 'trend-down'}">
                        {'↑' if profit >= 0 else '↓'} Profit margin volume
                    </div>
                </div>
                """, unsafe_allow_html=True)
                
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Profit Margin</div>
                    <div class="metric-value">{margin:.2f}%</div>
                    <div class="metric-trend {'trend-up' if margin >= 15 else 'trend-neutral'}">Profit to revenue ratio</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col5:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Total Orders</div>
                    <div class="metric-value">{orders:,}</div>
                    <div class="metric-trend trend-neutral">Unique orders processed</div>
                </div>
                """, unsafe_allow_html=True)
        
        st.markdown("<div style='height: 20px;'></div>", unsafe_allow_html=True)
        
        # 2. Charts: Trends & Distribution
        col_left, col_right = st.columns([2, 1])
        
        with col_left:
            # Revenue & Profit Trend Query
            trend_query = f"""
                SELECT 
                    d.year,
                    d.month,
                    d.month_name,
                    SUM(f.revenue) as revenue,
                    SUM(f.profit) as profit
                FROM FactOrders f
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                {where_sql}
                GROUP BY d.year, d.month, d.month_name
                ORDER BY d.year, d.month
            """
            trend_df = run_query(trend_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not trend_df.empty:
                trend_df['period'] = trend_df['month_name'] + " " + trend_df['year'].astype(str)
                fig_trend = go.Figure()
                fig_trend.add_trace(go.Scatter(x=trend_df['period'], y=trend_df['revenue'], name="Revenue", line=dict(color="#6366f1", width=3)))
                fig_trend.add_trace(go.Scatter(x=trend_df['period'], y=trend_df['profit'], name="Profit", line=dict(color="#10b981", width=3)))
                fig_trend.update_layout(title="Monthly Net Revenue vs Net Profit Trends", height=380)
                st.plotly_chart(apply_chart_style(fig_trend), use_container_width=True)
            else:
                st.info("No trend data available for current selection.")
            st.markdown("</div>", unsafe_allow_html=True)
            
        with col_right:
            # Order Status Query
            status_query = f"""
                SELECT 
                    f.order_status,
                    COUNT(DISTINCT f.order_id) as orders_count
                FROM FactOrders f
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                {where_sql}
                GROUP BY f.order_status
                ORDER BY orders_count DESC
            """
            status_df = run_query(status_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not status_df.empty:
                fig_status = px.pie(
                    status_df, 
                    names='order_status', 
                    values='orders_count', 
                    hole=0.6,
                    color_discrete_sequence=px.colors.qualitative.Pastel
                )
                fig_status.update_layout(title="Order Fulfillment Statuses", height=380)
                st.plotly_chart(apply_chart_style(fig_status), use_container_width=True)
            else:
                st.info("No status data available for current selection.")
            st.markdown("</div>", unsafe_allow_html=True)
            
        # 3. Geographical sales map
        st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
        geo_query = f"""
            SELECT 
                c.country,
                SUM(f.revenue) as revenue,
                COUNT(DISTINCT f.order_id) as orders_count
            FROM FactOrders f
            LEFT JOIN DimCustomer c ON f.customer_key = c.customer_key
            LEFT JOIN DimDate d ON f.order_date_key = d.date_key
            LEFT JOIN DimMarket m ON f.market_key = m.market_key
            {where_sql}
            GROUP BY c.country
            ORDER BY revenue DESC
        """
        geo_df = run_query(geo_query)
        
        if not geo_df.empty:
            fig_map = px.choropleth(
                geo_df, 
                locations="country", 
                locationmode="country names",
                color="revenue", 
                hover_name="country", 
                hover_data=["orders_count"],
                color_continuous_scale="Purples", 
                title="Global Sales Distribution Map"
            )
            fig_map.update_layout(height=450)
            st.plotly_chart(apply_chart_style(fig_map), use_container_width=True)
        else:
            st.info("No geo sales data available for current selection.")
        st.markdown("</div>", unsafe_allow_html=True)

    # ----------------------------------------------------
    # VIEW: Supply Chain & Logistics
    # ----------------------------------------------------
    elif page == "🚚 Supply Chain & Logistics":
        st.markdown("<h1 style='margin-bottom: 5px;'>Supply Chain & Shipping Performance</h1>", unsafe_allow_html=True)
        st.markdown("<p style='color: #9ca3af;'>Detailed analysis of shipping efficiency, late delivery risk factors, and transit delays.</p>", unsafe_allow_html=True)
        
        # Shipping Delay KPIs
        delay_kpi_query = f"""
            SELECT 
                COUNT(*) as total_shipments,
                SUM(CASE WHEN s.delivery_status = 'Late delivery' THEN 1 ELSE 0 END) as late_count,
                AVG(f.days_shipping_real) as avg_actual,
                AVG(f.days_shipping_scheduled) as avg_sched,
                SUM(f.shipping_cost) as total_shipping_cost
            FROM FactOrders f
            LEFT JOIN DimShipping s ON f.shipping_key = s.shipping_key
            LEFT JOIN DimDate d ON f.order_date_key = d.date_key
            LEFT JOIN DimMarket m ON f.market_key = m.market_key
            {where_sql}
        """
        delay_df = run_query(delay_kpi_query)
        
        if not delay_df.empty:
            total_s = delay_df.iloc[0]['total_shipments'] or 0
            late_s = delay_df.iloc[0]['late_count'] or 0
            avg_a = delay_df.iloc[0]['avg_actual'] or 0
            avg_s = delay_df.iloc[0]['avg_sched'] or 0
            ship_cost = delay_df.iloc[0]['total_shipping_cost'] or 0
            delay_rate = (late_s / total_s) * 100 if total_s > 0 else 0
            
            # Display KPIs inside glassmorphic cards
            col1, col2, col3, col4, col5 = st.columns(5)
            
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Total Shipments</div>
                    <div class="metric-value">{total_s:,}</div>
                    <div class="metric-trend trend-neutral">Items shipped</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Late Shipments</div>
                    <div class="metric-value">{late_s:,}</div>
                    <div class="metric-trend {'trend-down' if late_s > 0 else 'trend-neutral'}">Late delivery flag</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col3:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Delay Rate</div>
                    <div class="metric-value">{delay_rate:.2f}%</div>
                    <div class="metric-trend {'trend-down' if delay_rate > 50 else 'trend-neutral'}">Percentage late deliveries</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Avg Shipping Days</div>
                    <div class="metric-value">{avg_a:.2f} Days</div>
                    <div class="metric-trend trend-neutral">Target schedule: {avg_s:.1f}</div>
                </div>
                """, unsafe_allow_html=True)
                
            with col5:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Total Shipping Cost</div>
                    <div class="metric-value">${ship_cost:,.0f}</div>
                    <div class="metric-trend trend-neutral">Synthesized cost matrix</div>
                </div>
                """, unsafe_allow_html=True)
        
        st.markdown("<div style='height: 20px;'></div>", unsafe_allow_html=True)
        
        col_left, col_right = st.columns([1, 1])
        
        with col_left:
            # Shipping Mode Comparison Query
            mode_query = f"""
                SELECT 
                    s.shipping_mode,
                    AVG(f.days_shipping_real) as avg_actual_days,
                    AVG(f.days_shipping_scheduled) as avg_scheduled_days
                FROM FactOrders f
                LEFT JOIN DimShipping s ON f.shipping_key = s.shipping_key
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                {where_sql}
                GROUP BY s.shipping_mode
            """
            mode_df = run_query(mode_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not mode_df.empty:
                fig_mode = go.Figure()
                fig_mode.add_trace(go.Bar(
                    x=mode_df['shipping_mode'], 
                    y=mode_df['avg_actual_days'], 
                    name="Actual Transit Time (Days)",
                    marker_color='#ef4444'
                ))
                fig_mode.add_trace(go.Bar(
                    x=mode_df['shipping_mode'], 
                    y=mode_df['avg_scheduled_days'], 
                    name="Scheduled Transit Time (Days)",
                    marker_color='#6366f1'
                ))
                fig_mode.update_layout(title="Transit Times: Actual vs Scheduled by Mode", barmode='group', height=380)
                st.plotly_chart(apply_chart_style(fig_mode), use_container_width=True)
            else:
                st.info("No shipping mode data available.")
            st.markdown("</div>", unsafe_allow_html=True)
            
        with col_right:
            # Late Delivery Risk by Market Query
            risk_query = f"""
                SELECT 
                    m.market_name,
                    AVG(s.late_delivery_risk) * 100 as late_risk_pct
                FROM FactOrders f
                LEFT JOIN DimShipping s ON f.shipping_key = s.shipping_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                {where_sql}
                GROUP BY m.market_name
                ORDER BY late_risk_pct DESC
            """
            risk_df = run_query(risk_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not risk_df.empty:
                fig_risk = px.bar(
                    risk_df, 
                    y='market_name', 
                    x='late_risk_pct', 
                    orientation='h',
                    title="Late Delivery Risk Index by Market (%)",
                    color='late_risk_pct',
                    color_continuous_scale="RdBu_r"
                )
                fig_risk.update_layout(height=380, coloraxis_showscale=False)
                st.plotly_chart(apply_chart_style(fig_risk), use_container_width=True)
            else:
                st.info("No market risk data available.")
            st.markdown("</div>", unsafe_allow_html=True)

    # ----------------------------------------------------
    # VIEW: Product & Customer View
    # ----------------------------------------------------
    elif page == "📦 Product & Customer":
        st.markdown("<h1 style='margin-bottom: 5px;'>Product and Customer Analytics</h1>", unsafe_allow_html=True)
        st.markdown("<p style='color: #9ca3af;'>Analytical summary of category profit margins, top-selling items, and market segments.</p>", unsafe_allow_html=True)
        
        col_left, col_right = st.columns([3, 2])
        
        with col_left:
            # Top 10 selling products
            top_prod_query = f"""
                SELECT 
                    p.product_name,
                    p.category_name,
                    SUM(f.revenue) as revenue,
                    SUM(f.profit) as profit
                FROM FactOrders f
                LEFT JOIN DimProduct p ON f.product_key = p.product_key
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                {where_sql}
                GROUP BY p.product_name, p.category_name
                ORDER BY revenue DESC
                LIMIT 10
            """
            top_prod_df = run_query(top_prod_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not top_prod_df.empty:
                fig_prod = px.bar(
                    top_prod_df, 
                    y='product_name', 
                    x='revenue', 
                    color='profit',
                    orientation='h',
                    color_continuous_scale="Viridis",
                    title="Top 10 Best Selling Products by Net Revenue & Net Profit",
                    labels={'product_name': 'Product Name', 'revenue': 'Revenue ($)'}
                )
                fig_prod.update_layout(height=400, coloraxis_colorbar=dict(title="Profit ($)"))
                fig_prod.gca().invert_yaxis() if hasattr(fig_prod, "gca") else None # Invert to put largest on top
                st.plotly_chart(apply_chart_style(fig_prod), use_container_width=True)
            else:
                st.info("No product metrics available.")
            st.markdown("</div>", unsafe_allow_html=True)
            
        with col_right:
            # Segment Sales Share
            segment_query = f"""
                SELECT 
                    c.segment,
                    SUM(f.revenue) as revenue,
                    COUNT(DISTINCT f.customer_key) as customers
                FROM FactOrders f
                LEFT JOIN DimCustomer c ON f.customer_key = c.customer_key
                LEFT JOIN DimDate d ON f.order_date_key = d.date_key
                LEFT JOIN DimMarket m ON f.market_key = m.market_key
                {where_sql}
                GROUP BY c.segment
            """
            segment_df = run_query(segment_query)
            
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            if not segment_df.empty:
                fig_seg = px.pie(
                    segment_df, 
                    names='segment', 
                    values='revenue', 
                    color_discrete_sequence=['#8b5cf6', '#10b981', '#3b82f6'],
                    title="Revenue Contribution by Customer Segment"
                )
                fig_seg.update_layout(height=400)
                st.plotly_chart(apply_chart_style(fig_seg), use_container_width=True)
            else:
                st.info("No segment metrics available.")
            st.markdown("</div>", unsafe_allow_html=True)
            
        # Category margin plot
        st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
        cat_query = f"""
            SELECT 
                p.category_name,
                SUM(f.revenue) as revenue,
                SUM(f.profit) as profit,
                (SUM(f.profit) / NULLIF(SUM(f.revenue), 0)) * 100 as margin
            FROM FactOrders f
            LEFT JOIN DimProduct p ON f.product_key = p.product_key
            LEFT JOIN DimDate d ON f.order_date_key = d.date_key
            LEFT JOIN DimMarket m ON f.market_key = m.market_key
            {where_sql}
            GROUP BY p.category_name
            ORDER BY revenue DESC
        """
        cat_df = run_query(cat_query)
        
        if not cat_df.empty:
            fig_cat = go.Figure()
            fig_cat.add_trace(go.Bar(
                x=cat_df['category_name'],
                y=cat_df['revenue'],
                name="Revenue ($)",
                marker_color='#6366f1'
            ))
            fig_cat.add_trace(go.Scatter(
                x=cat_df['category_name'],
                y=cat_df['margin'],
                name="Margin (%)",
                yaxis="y2",
                line=dict(color='#10b981', width=3),
                mode='lines+markers'
            ))
            
            fig_cat.update_layout(
                title="Category Performance Analysis: Sales Volume vs Profit Margin (%)",
                height=450,
                yaxis2=dict(
                    title="Profit Margin (%)",
                    anchor="x",
                    overlaying="y",
                    side="right",
                    gridcolor='rgba(0,0,0,0)',
                    showgrid=False
                ),
                yaxis=dict(title="Net Revenue ($)")
            )
            st.plotly_chart(apply_chart_style(fig_cat), use_container_width=True)
        else:
            st.info("No category metrics available.")
        st.markdown("</div>", unsafe_allow_html=True)

    # ----------------------------------------------------
    # VIEW: Data Governance & Quality Report
    # ----------------------------------------------------
    elif page == "🛡️ Data Governance":
        st.markdown("<h1 style='margin-bottom: 5px;'>Enterprise Data Governance Report</h1>", unsafe_allow_html=True)
        st.markdown("<p style='color: #9ca3af;'>Operational data quality metrics, validation rules log, and missing data audits.</p>", unsafe_allow_html=True)
        
        # Load the governance report JSON
        report = load_quality_report()
        
        if report:
            score_info = report.get("quality_score", {})
            null_info = report.get("null_checks", {})
            dup_info = report.get("duplicate_checks", {})
            inv_info = report.get("invalid_checks", {})
            
            col_score, col_details = st.columns([1, 3])
            
            with col_score:
                st.markdown("<div class='chart-container gov-card' style='text-align: center;'>", unsafe_allow_html=True)
                score = score_info.get("overall_score", 0)
                grade = score_info.get("grade", "N/A")
                st.markdown(f"""
                    <div class="gov-score-circle">
                        <div class="gov-score-value">{score}</div>
                        <div class="gov-score-label">Score / 100</div>
                    </div>
                    <h3 style='margin-bottom: 5px; color: #ffffff;'>Grade: {grade}</h3>
                    <p style='color: #10b981; font-weight: 600; font-size: 13px;'>
                        Status: {"PASS" if score >= 80 else "WARNING" if score >= 60 else "FAIL"}
                    </p>
                """, unsafe_allow_html=True)
                st.markdown("</div>", unsafe_allow_html=True)
                
            with col_details:
                st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
                st.markdown("<h3 style='margin-top: 0;'>Data Quality Penalty Audit</h3>", unsafe_allow_html=True)
                
                null_p = score_info.get("null_penalty", 0)
                dup_p = score_info.get("duplicate_penalty", 0)
                inv_p = score_info.get("invalid_penalty", 0)
                
                col_n, col_d, col_i = st.columns(3)
                with col_n:
                    st.metric(label="Null Fields Penalty", value=f"-{null_p:.1f}", delta="Average column null rate", delta_color="inverse")
                with col_d:
                    st.metric(label="Duplicates Penalty", value=f"-{dup_p:.1f}", delta="Order Item ID repeats", delta_color="inverse")
                with col_i:
                    st.metric(label="Data Integrity Penalty", value=f"-{inv_p:.1f}", delta="Logical constraints failed", delta_color="inverse")
                st.markdown("</div>", unsafe_allow_html=True)
                
            # Table of validation rules
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            st.markdown("<h3>Validation Rules Enforcement Log</h3>", unsafe_allow_html=True)
            
            # Formulating DataFrame from JSON checks
            val_rules = [
                {
                    "Rule ID": "VAL_01",
                    "Rule Description": f"Primary Key '{dup_info.get('primary_key', 'Order Item Id')}' Uniqueness",
                    "Violations Count": f"{dup_info.get('duplicate_count', 0):,}",
                    "Violations Rate (%)": f"{dup_info.get('duplicate_percentage', 0.0):.2f}%",
                    "Status": "PASS" if dup_info.get('duplicate_count', 0) == 0 else "WARNING"
                },
                {
                    "Rule ID": "VAL_02",
                    "Rule Description": "Shipping Date >= Order Date (Chronology check)",
                    "Violations Count": f"{inv_info.get('date_chronology_errors', 0):,}",
                    "Violations Rate (%)": f"{inv_info.get('date_chronology_percentage', 0.0):.2f}%",
                    "Status": "PASS" if inv_info.get('date_chronology_errors', 0) == 0 else "FAIL"
                },
                {
                    "Rule ID": "VAL_03",
                    "Rule Description": "Order Item Quantity > 0 (Volume consistency check)",
                    "Violations Count": f"{inv_info.get('invalid_quantity_count', 0):,}",
                    "Violations Rate (%)": f"{inv_info.get('invalid_quantity_percentage', 0.0):.2f}%",
                    "Status": "PASS" if inv_info.get('invalid_quantity_count', 0) == 0 else "FAIL"
                },
                {
                    "Rule ID": "VAL_04",
                    "Rule Description": "Gross & Net Sales Values >= 0 (Financial constraint)",
                    "Violations Count": f"{inv_info.get('invalid_sales_count', 0):,}",
                    "Violations Rate (%)": f"{inv_info.get('invalid_sales_percentage', 0.0):.2f}%",
                    "Status": "PASS" if inv_info.get('invalid_sales_count', 0) == 0 else "FAIL"
                },
                {
                    "Rule ID": "VAL_05",
                    "Rule Description": "Essential Key Fields (IDs) Non-Null (Star schema joins)",
                    "Violations Count": f"{inv_info.get('null_keys_count', 0):,}",
                    "Violations Rate (%)": f"{inv_info.get('null_keys_percentage', 0.0):.2f}%",
                    "Status": "PASS" if inv_info.get('null_keys_count', 0) == 0 else "FAIL"
                }
            ]
            
            val_df = pd.DataFrame(val_rules)
            st.dataframe(val_df, use_container_width=True, hide_index=True)
            st.markdown("</div>", unsafe_allow_html=True)
            
            # Column Null Bar Plot
            st.markdown("<div class='chart-container'>", unsafe_allow_html=True)
            st.markdown("<h3>Top 10 Columns by Missing Values Rate (%)</h3>", unsafe_allow_html=True)
            
            null_pcts = null_info.get("percentages", {})
            # Sort descending
            sorted_nulls = sorted(null_pcts.items(), key=lambda x: x[1], reverse=True)[:10]
            if sorted_nulls:
                null_cols = [x[0] for x in sorted_nulls]
                null_rates = [x[1] for x in sorted_nulls]
                
                fig_null = px.bar(
                    x=null_rates, 
                    y=null_cols, 
                    orientation='h', 
                    color=null_rates,
                    color_continuous_scale="Purples",
                    labels={'x': 'Missing Values (%)', 'y': 'Column Name'}
                )
                fig_null.update_layout(height=350, coloraxis_showscale=False)
                fig_null.gca().invert_yaxis() if hasattr(fig_null, "gca") else None
                st.plotly_chart(apply_chart_style(fig_null), use_container_width=True)
            else:
                st.info("No missing values detected.")
            st.markdown("</div>", unsafe_allow_html=True)
        else:
            st.info("Quality report json not found. Please run the ETL pipeline first to generate the report.")
