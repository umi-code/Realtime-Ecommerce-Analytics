"""
Real-Time E-Commerce Analytics Dashboard
Purpose: Interactive Streamlit dashboard for real-time metrics
Author: Data Engineering Team
"""

import streamlit as st
import plotly.graph_objects as go
import plotly.express as px
import pandas as pd
import boto3
from datetime import datetime, timedelta
import time

# Page config
st.set_page_config(
    page_title="Real-Time E-Commerce Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Title
st.title("🛒 Real-Time E-Commerce Analytics Dashboard")
st.markdown("Live sales and customer behavior insights powered by Kafka & Spark")

# Sidebar
st.sidebar.header("Filters")
time_range = st.sidebar.selectbox("Time Range", ["Last 5 min", "Last 15 min", "Last Hour", "Last 24 Hours"])
category_filter = st.sidebar.multiselect("Category", ["Electronics", "Sports", "Home", "Fashion"], default=["Electronics", "Sports"])

# Auto-refresh
refresh_interval = st.sidebar.slider("Refresh Interval (seconds)", 5, 60, 10)
st.sidebar.info(f"Dashboard refreshes every {refresh_interval} seconds")

# Metrics Row
col1, col2, col3, col4 = st.columns(4)

# Sample data (replace with DynamoDB queries)
total_revenue = 125847.50
total_orders = 1543
avg_order_value = 81.60
active_users = 342

with col1:
    st.metric("💰 Total Revenue", f"${total_revenue:,.2f}", delta="+12.5%")

with col2:
    st.metric("🛍️ Total Orders", f"{total_orders:,}", delta="+8.3%")

with col3:
    st.metric("📊 Avg Order Value", f"${avg_order_value:.2f}", delta="+3.2%")

with col4:
    st.metric("👥 Active Users", f"{active_users:,}", delta="+15.7%")

# Charts Row 1
col1, col2 = st.columns(2)

with col1:
    st.subheader("📈 Revenue Trend (Last Hour)")
    
    # Sample data
    df_revenue = pd.DataFrame({
        'time': pd.date_range(end=datetime.now(), periods=12, freq='5min'),
        'revenue': [8500, 9200, 8800, 10500, 11200, 9800, 10800, 11500, 12000, 11800, 12500, 13000]
    })
    
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=df_revenue['time'],
        y=df_revenue['revenue'],
        mode='lines+markers',
        name='Revenue',
        line=dict(color='#1f77b4', width=3),
        fill='tozeroy'
    ))
    fig.update_layout(
        xaxis_title="Time",
        yaxis_title="Revenue ($)",
        hovermode='x unified',
        height=300
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("📦 Top Selling Products")
    
    df_products = pd.DataFrame({
        'product': ['Smart Watch', 'Wireless Headphones', 'Running Shoes', 'Coffee Maker', 'Laptop Stand'],
        'sales': [145, 132, 118, 95, 87]
    })
    
    fig = px.bar(df_products, x='sales', y='product', orientation='h',
                 color='sales', color_continuous_scale='Blues')
    fig.update_layout(showlegend=False, height=300)
    st.plotly_chart(fig, use_container_width=True)

# Charts Row 2
col1, col2 = st.columns(2)

with col1:
    st.subheader("🎯 Sales by Category")
    
    df_category = pd.DataFrame({
        'category': ['Electronics', 'Sports', 'Home', 'Fashion'],
        'sales': [45000, 32000, 28000, 20000]
    })
    
    fig = px.pie(df_category, values='sales', names='category',
                 color_discrete_sequence=px.colors.sequential.Blues_r)
    fig.update_traces(textposition='inside', textinfo='percent+label')
    fig.update_layout(height=300)
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("🌍 Sales by Country")
    
    df_country = pd.DataFrame({
        'country': ['USA', 'UK', 'Japan', 'India', 'Germany'],
        'sales': [52000, 28000, 22000, 15000, 8000]
    })
    
    fig = px.bar(df_country, x='country', y='sales',
                 color='sales', color_continuous_scale='Viridis')
    fig.update_layout(showlegend=False, height=300)
    st.plotly_chart(fig, use_container_width=True)

# Live Activity Feed
st.subheader("🔴 Live Activity Feed")

activity_data = [
    {"time": "12:45:32", "event": "Purchase", "user": "user_523", "product": "Smart Watch", "amount": "$299.99"},
    {"time": "12:45:28", "event": "Add to Cart", "user": "user_891", "product": "Running Shoes", "amount": "$89.99"},
    {"time": "12:45:25", "event": "Purchase", "user": "user_234", "product": "Wireless Headphones", "amount": "$79.99"},
    {"time": "12:45:20", "event": "Page View", "user": "user_456", "product": "Coffee Maker", "amount": "-"},
    {"time": "12:45:18", "event": "Purchase", "user": "user_789", "product": "Yoga Mat", "amount": "$29.99"},
]

df_activity = pd.DataFrame(activity_data)
st.dataframe(df_activity, use_container_width=True, hide_index=True)

# Footer
st.markdown("---")
st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | Data source: Kafka + Spark Streaming + DynamoDB")

# Auto-refresh logic
time.sleep(refresh_interval)
st.rerun()
