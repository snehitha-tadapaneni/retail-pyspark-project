import streamlit as st
import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine
import os

# Database Connection
POSTGRES_USER = os.getenv("POSTGRES_USER", "retail_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "retail_pass")
POSTGRES_DB = os.getenv("POSTGRES_DB", "retail_db")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

@st.cache_resource
def get_engine():
    url = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    return create_engine(url)

@st.cache_data(ttl=300)
def load_data(query: str):
    engine = get_engine()
    return pd.read_sql(query, engine)

def get_store_kpis():
    return load_data("SELECT * FROM mart_daily_store_kpis ORDER BY date_id DESC")

def get_product_kpis():
    return load_data("SELECT * FROM mart_product_performance")

def main():
    st.set_page_config(page_title="Retail Sales Analytics", page_icon="🛒", layout="wide")
    st.title("🛒 Retail Sales & Inventory Performance Dashboard")
    st.markdown("Automated Lakehouse Pipeline (PySpark Bronze ➔ Silver ➔ Gold ➔ Postgres)")
    
    try:
        store_kpis = get_store_kpis()
        product_kpis = get_product_kpis()
    except Exception as e:
        st.error(f"Could not connect to Warehouse or tables missing. Has the pipeline run? Error: {e}")
        return

    if store_kpis.empty or product_kpis.empty:
        st.warning("No data found in marts. Please run the pipeline.")
        return

    # Sidebar
    st.sidebar.header("Filter Analytics")
    # Date relative filters (simulate)
    min_date = store_kpis["date_id"].min()
    max_date = store_kpis["date_id"].max()
    date_filter = st.sidebar.date_input("Select Date Range", [min_date, max_date], min_value=min_date, max_value=max_date)

    filtered_store = store_kpis
    if len(date_filter) == 2:
        start_date, end_date = date_filter
        if isinstance(start_date, str):
            start_date = pd.to_datetime(start_date).date()
            end_date = pd.to_datetime(end_date).date()
        filtered_store = store_kpis[(store_kpis["date_id"].dt.date >= start_date) & (store_kpis["date_id"].dt.date <= end_date)]

    # Top Level KPIs
    st.markdown("### 📊 Business Performance KPIs")
    col1, col2, col3, col4, col5 = st.columns(5)
    
    total_rev = filtered_store["daily_revenue"].sum()
    total_margin = filtered_store["daily_margin"].sum()
    margin_pct = (total_margin / total_rev * 100) if total_rev > 0 else 0
    total_units = filtered_store["units_sold"].sum()
    avg_aov = filtered_store["aov"].mean()
    
    col1.metric("Gross Revenue", f"${total_rev:,.2f}")
    col2.metric("Total Margin", f"${total_margin:,.2f}")
    col3.metric("Margin %", f"{margin_pct:.1f}%")
    col4.metric("Units Sold", f"{total_units:,.0f}")
    col5.metric("Avg Order Value (AOV)", f"${avg_aov:,.2f}")

    st.markdown("---")

    # Time Series Trends
    st.markdown("### 📈 Revenue Trends (Rolling 7-Day Window)")
    trend_data = filtered_store.groupby("date_id").agg({"daily_revenue":"sum", "rolling_7d_revenue":"sum"}).reset_index()
    fig_trend = px.line(trend_data, x="date_id", y=["daily_revenue", "rolling_7d_revenue"], 
                        labels={"value": "Revenue ($)", "date_id": "Date", "variable": "Metric"})
    st.plotly_chart(fig_trend, use_container_width=True)

    # Left Column: Product Rankings, Right Column: Store Performance
    row2_col1, row2_col2 = st.columns(2)

    with row2_col1:
        st.markdown("### 🏆 Top Products by Net Revenue")
        top_products = product_kpis.sort_values(by="total_net_revenue", ascending=False).head(10)
        fig_prod = px.bar(top_products, x="total_net_revenue", y="product_id", color="category", orientation="h",
                          hover_data=["total_margin", "brand"], 
                          labels={"total_net_revenue": "Net Revenue ($)", "product_id": "Product ID"})
        fig_prod.update_layout(yaxis={'categoryorder':'total ascending'})
        st.plotly_chart(fig_prod, use_container_width=True)

    with row2_col2:
        st.markdown("### 🏬 Performance by Category")
        cat_performance = product_kpis.groupby("category").agg({"total_net_revenue": "sum", "total_margin": "sum"}).reset_index()
        fig_cat = px.pie(cat_performance, values="total_net_revenue", names="category", hole=0.4)
        st.plotly_chart(fig_cat, use_container_width=True)

    st.markdown("### 🛒 Product Mart Raw Data")
    st.dataframe(product_kpis.sort_values(by="category_revenue_rank").head(100), use_container_width=True)

if __name__ == "__main__":
    main()
