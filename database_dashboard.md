# Project 1: Database and Dashboard Files

## src/database.py

```python
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, Text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import pandas as pd
import logging
from datetime import datetime
import os
from typing import List, Dict

Base = declarative_base()

class WeatherData(Base):
    __tablename__ = 'weather_data'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    timestamp = Column(DateTime, nullable=False)
    location_name = Column(String(100), nullable=False)
    latitude = Column(Float, nullable=False)
    longitude = Column(Float, nullable=False)
    temperature = Column(Float, nullable=False)
    feels_like = Column(Float, nullable=False)
    humidity = Column(Integer, nullable=False)
    pressure = Column(Float, nullable=False)
    weather_main = Column(String(50), nullable=False)
    weather_description = Column(String(200), nullable=False)
    wind_speed = Column(Float, default=0)
    wind_direction = Column(Float, default=0)
    cloudiness = Column(Integer, default=0)
    visibility = Column(Integer, default=0)
    country = Column(String(10), nullable=False)
    temp_category = Column(String(20))
    humidity_level = Column(String(20))
    pressure_trend = Column(String(20))
    comfort_index = Column(Float)

class StockData(Base):
    __tablename__ = 'stock_data'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    timestamp = Column(DateTime, nullable=False)
    symbol = Column(String(10), nullable=False)
    data_timestamp = Column(DateTime, nullable=False)
    open_price = Column(Float, nullable=False)
    high_price = Column(Float, nullable=False)
    low_price = Column(Float, nullable=False)
    close_price = Column(Float, nullable=False)
    volume = Column(Integer, nullable=False)
    price_range = Column(Float)
    price_change = Column(Float)
    price_change_percent = Column(Float)
    movement_category = Column(String(20))
    volatility = Column(Float)

class ETLLogs(Base):
    __tablename__ = 'etl_logs'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    timestamp = Column(DateTime, nullable=False)
    job_type = Column(String(50), nullable=False)
    status = Column(String(20), nullable=False)
    records_processed = Column(Integer, default=0)
    error_message = Column(Text)
    execution_time = Column(Float)

class DatabaseManager:
    def __init__(self, database_url: str = None):
        if database_url is None:
            database_url = os.getenv('DATABASE_URL', 'sqlite:///data/etl_data.db')
        
        self.engine = create_engine(database_url, echo=False)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
        
        # Create tables if they don't exist
        os.makedirs('data', exist_ok=True)
        Base.metadata.create_all(bind=self.engine)
        
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)

    def save_weather_data(self, df: pd.DataFrame) -> int:
        """Save weather data to database"""
        if df.empty:
            return 0
        
        try:
            records_saved = df.to_sql('weather_data', self.engine, if_exists='append', index=False)
            self.logger.info(f"Saved {len(df)} weather records to database")
            return len(df)
        except Exception as e:
            self.logger.error(f"Error saving weather data: {e}")
            return 0

    def save_stock_data(self, df: pd.DataFrame) -> int:
        """Save stock data to database"""
        if df.empty:
            return 0
        
        try:
            records_saved = df.to_sql('stock_data', self.engine, if_exists='append', index=False)
            self.logger.info(f"Saved {len(df)} stock records to database")
            return len(df)
        except Exception as e:
            self.logger.error(f"Error saving stock data: {e}")
            return 0

    def log_etl_job(self, job_type: str, status: str, records_processed: int = 0, 
                    error_message: str = None, execution_time: float = None):
        """Log ETL job execution"""
        try:
            log_entry = {
                'timestamp': datetime.now(),
                'job_type': job_type,
                'status': status,
                'records_processed': records_processed,
                'error_message': error_message,
                'execution_time': execution_time
            }
            
            log_df = pd.DataFrame([log_entry])
            log_df.to_sql('etl_logs', self.engine, if_exists='append', index=False)
            
        except Exception as e:
            self.logger.error(f"Error logging ETL job: {e}")

    def get_latest_weather_data(self, limit: int = 100) -> pd.DataFrame:
        """Get latest weather data"""
        try:
            query = f"""
            SELECT * FROM weather_data 
            ORDER BY timestamp DESC 
            LIMIT {limit}
            """
            return pd.read_sql(query, self.engine)
        except Exception as e:
            self.logger.error(f"Error fetching weather data: {e}")
            return pd.DataFrame()

    def get_latest_stock_data(self, limit: int = 100) -> pd.DataFrame:
        """Get latest stock data"""
        try:
            query = f"""
            SELECT * FROM stock_data 
            ORDER BY timestamp DESC 
            LIMIT {limit}
            """
            return pd.read_sql(query, self.engine)
        except Exception as e:
            self.logger.error(f"Error fetching stock data: {e}")
            return pd.DataFrame()

    def get_weather_by_location(self, location: str, hours: int = 24) -> pd.DataFrame:
        """Get weather data for specific location within time range"""
        try:
            query = f"""
            SELECT * FROM weather_data 
            WHERE location_name = '{location}' 
            AND timestamp >= datetime('now', '-{hours} hours')
            ORDER BY timestamp DESC
            """
            return pd.read_sql(query, self.engine)
        except Exception as e:
            self.logger.error(f"Error fetching weather data for {location}: {e}")
            return pd.DataFrame()

    def get_stock_by_symbol(self, symbol: str, hours: int = 24) -> pd.DataFrame:
        """Get stock data for specific symbol within time range"""
        try:
            query = f"""
            SELECT * FROM stock_data 
            WHERE symbol = '{symbol}' 
            AND timestamp >= datetime('now', '-{hours} hours')
            ORDER BY timestamp DESC
            """
            return pd.read_sql(query, self.engine)
        except Exception as e:
            self.logger.error(f"Error fetching stock data for {symbol}: {e}")
            return pd.DataFrame()

    def get_etl_logs(self, limit: int = 50) -> pd.DataFrame:
        """Get recent ETL logs"""
        try:
            query = f"""
            SELECT * FROM etl_logs 
            ORDER BY timestamp DESC 
            LIMIT {limit}
            """
            return pd.read_sql(query, self.engine)
        except Exception as e:
            self.logger.error(f"Error fetching ETL logs: {e}")
            return pd.DataFrame()

    def cleanup_old_data(self, days: int = 30):
        """Remove data older than specified days"""
        try:
            with self.engine.connect() as conn:
                # Clean weather data
                weather_result = conn.execute(f"""
                    DELETE FROM weather_data 
                    WHERE timestamp < datetime('now', '-{days} days')
                """)
                
                # Clean stock data
                stock_result = conn.execute(f"""
                    DELETE FROM stock_data 
                    WHERE timestamp < datetime('now', '-{days} days')
                """)
                
                # Clean logs
                log_result = conn.execute(f"""
                    DELETE FROM etl_logs 
                    WHERE timestamp < datetime('now', '-{days} days')
                """)
                
                conn.commit()
                
                self.logger.info(f"Cleaned up old data: "
                               f"Weather: {weather_result.rowcount}, "
                               f"Stock: {stock_result.rowcount}, "
                               f"Logs: {log_result.rowcount}")
                
        except Exception as e:
            self.logger.error(f"Error cleaning old data: {e}")
```

## dashboard/streamlit_app.py

```python
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import yaml
import sys
import os

# Add src directory to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src'))

from database import DatabaseManager

# Page configuration
st.set_page_config(
    page_title="Multi-Source Data Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Load configuration
@st.cache_resource
def load_config():
    with open('config/config.yaml', 'r') as file:
        return yaml.safe_load(file)

# Initialize database manager
@st.cache_resource
def init_db():
    return DatabaseManager()

config = load_config()
db = init_db()

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: bold;
        text-align: center;
        margin-bottom: 2rem;
        color: #1f77b4;
    }
    .metric-card {
        background-color: #f0f2f6;
        padding: 1rem;
        border-radius: 0.5rem;
        border-left: 4px solid #1f77b4;
    }
    .section-header {
        font-size: 1.5rem;
        font-weight: bold;
        margin-top: 2rem;
        margin-bottom: 1rem;
        color: #2c3e50;
    }
</style>
""", unsafe_allow_html=True)

# Title
st.markdown('<div class="main-header">🌟 Multi-Source Data Dashboard</div>', unsafe_allow_html=True)

# Sidebar
st.sidebar.title("Dashboard Controls")

# Auto-refresh option
auto_refresh = st.sidebar.checkbox("Auto-refresh (5 min)", value=False)
if auto_refresh:
    st.rerun()

# Data source selection
data_sources = st.sidebar.multiselect(
    "Select Data Sources",
    options=["Weather", "Stocks", "ETL Logs"],
    default=["Weather", "Stocks"]
)

# Time range selection
time_range = st.sidebar.selectbox(
    "Time Range",
    options=["Last 1 hour", "Last 6 hours", "Last 24 hours", "Last 7 days"],
    index=2
)

# Convert time range to hours
time_map = {
    "Last 1 hour": 1,
    "Last 6 hours": 6,
    "Last 24 hours": 24,
    "Last 7 days": 168
}
hours = time_map[time_range]

# Refresh button
if st.sidebar.button("🔄 Refresh Data"):
    st.cache_data.clear()
    st.rerun()

# Main content
col1, col2 = st.columns([2, 1])

with col2:
    st.markdown('<div class="section-header">📈 Quick Stats</div>', unsafe_allow_html=True)
    
    # Get latest data counts
    try:
        weather_count = len(db.get_latest_weather_data(limit=1000))
        stock_count = len(db.get_latest_stock_data(limit=1000))
        
        st.metric("Weather Records", weather_count)
        st.metric("Stock Records", stock_count)
        
        # Last update time
        weather_data = db.get_latest_weather_data(limit=1)
        if not weather_data.empty:
            last_update = pd.to_datetime(weather_data.iloc[0]['timestamp'])
            st.metric("Last Update", last_update.strftime("%H:%M:%S"))
        
    except Exception as e:
        st.error(f"Error loading stats: {e}")

with col1:
    # Weather Data Section
    if "Weather" in data_sources:
        st.markdown('<div class="section-header">🌤️ Weather Data</div>', unsafe_allow_html=True)
        
        try:
            weather_df = db.get_latest_weather_data(limit=200)
            
            if not weather_df.empty:
                weather_df['timestamp'] = pd.to_datetime(weather_df['timestamp'])
                
                # Location selector
                locations = weather_df['location_name'].unique()
                selected_location = st.selectbox("Select Location", locations)
                
                # Filter by location and time
                location_data = weather_df[
                    (weather_df['location_name'] == selected_location) &
                    (weather_df['timestamp'] >= datetime.now() - timedelta(hours=hours))
                ]
                
                if not location_data.empty:
                    # Current conditions
                    latest = location_data.iloc[0]
                    
                    col_w1, col_w2, col_w3, col_w4 = st.columns(4)
                    with col_w1:
                        st.metric("Temperature", f"{latest['temperature']:.1f}°C")
                    with col_w2:
                        st.metric("Humidity", f"{latest['humidity']}%")
                    with col_w3:
                        st.metric("Pressure", f"{latest['pressure']:.0f} hPa")
                    with col_w4:
                        st.metric("Wind Speed", f"{latest['wind_speed']:.1f} m/s")
                    
                    # Temperature trend chart
                    if len(location_data) > 1:
                        fig_temp = px.line(
                            location_data.sort_values('timestamp'),
                            x='timestamp',
                            y='temperature',
                            title=f'Temperature Trend - {selected_location}',
                            labels={'temperature': 'Temperature (°C)', 'timestamp': 'Time'}
                        )
                        fig_temp.update_layout(height=400)
                        st.plotly_chart(fig_temp, use_container_width=True)
                    
                    # Weather distribution
                    weather_dist = weather_df['weather_main'].value_counts()
                    fig_dist = px.pie(
                        values=weather_dist.values,
                        names=weather_dist.index,
                        title="Weather Conditions Distribution (All Locations)"
                    )
                    st.plotly_chart(fig_dist, use_container_width=True)
                
            else:
                st.info("No weather data available for the selected time range.")
                
        except Exception as e:
            st.error(f"Error loading weather data: {e}")

    # Stock Data Section
    if "Stocks" in data_sources:
        st.markdown('<div class="section-header">📈 Stock Data</div>', unsafe_allow_html=True)
        
        try:
            stock_df = db.get_latest_stock_data(limit=500)
            
            if not stock_df.empty:
                stock_df['timestamp'] = pd.to_datetime(stock_df['timestamp'])
                stock_df['data_timestamp'] = pd.to_datetime(stock_df['data_timestamp'])
                
                # Symbol selector
                symbols = stock_df['symbol'].unique()
                selected_symbol = st.selectbox("Select Stock Symbol", symbols)
                
                # Filter by symbol and time
                symbol_data = stock_df[
                    (stock_df['symbol'] == selected_symbol) &
                    (stock_df['timestamp'] >= datetime.now() - timedelta(hours=hours))
                ]
                
                if not symbol_data.empty:
                    # Current price info
                    latest = symbol_data.iloc[0]
                    
                    col_s1, col_s2, col_s3, col_s4 = st.columns(4)
                    with col_s1:
                        st.metric("Current Price", f"${latest['close_price']:.2f}")
                    with col_s2:
                        change = latest['price_change']
                        st.metric("Price Change", f"${change:.2f}", delta=f"{change:.2f}")
                    with col_s3:
                        change_pct = latest['price_change_percent']
                        st.metric("Change %", f"{change_pct:.2f}%", delta=f"{change_pct:.2f}%")
                    with col_s4:
                        st.metric("Volume", f"{latest['volume']:,}")
                    
                    # Price chart
                    if len(symbol_data) > 1:
                        symbol_data_sorted = symbol_data.sort_values('data_timestamp')
                        
                        fig_stock = go.Figure()
                        fig_stock.add_trace(go.Scatter(
                            x=symbol_data_sorted['data_timestamp'],
                            y=symbol_data_sorted['close_price'],
                            mode='lines+markers',
                            name='Close Price',
                            line=dict(color='#1f77b4', width=2)
                        ))
                        
                        fig_stock.update_layout(
                            title=f'{selected_symbol} Price Trend',
                            xaxis_title='Time',
                            yaxis_title='Price ($)',
                            height=400
                        )
                        st.plotly_chart(fig_stock, use_container_width=True)
                    
                    # Price movement distribution
                    movement_dist = stock_df['movement_category'].value_counts()
                    fig_movement = px.bar(
                        x=movement_dist.index,
                        y=movement_dist.values,
                        title="Price Movement Distribution (All Symbols)",
                        labels={'x': 'Movement Category', 'y': 'Count'}
                    )
                    st.plotly_chart(fig_movement, use_container_width=True)
                
            else:
                st.info("No stock data available for the selected time range.")
                
        except Exception as e:
            st.error(f"Error loading stock data: {e}")

    # ETL Logs Section
    if "ETL Logs" in data_sources:
        st.markdown('<div class="section-header">📋 ETL Job Logs</div>', unsafe_allow_html=True)
        
        try:
            logs_df = db.get_etl_logs(limit=20)
            
            if not logs_df.empty:
                logs_df['timestamp'] = pd.to_datetime(logs_df['timestamp'])
                
                # Success rate
                success_rate = (logs_df['status'] == 'success').mean() * 100
                st.metric("Success Rate", f"{success_rate:.1f}%")
                
                # Recent logs table
                display_logs = logs_df[['timestamp', 'job_type', 'status', 'records_processed', 'execution_time']].copy()
                display_logs['timestamp'] = display_logs['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')
                
                st.dataframe(
                    display_logs,
                    use_container_width=True,
                    hide_index=True
                )
                
                # Job status distribution
                status_dist = logs_df['status'].value_counts()
                fig_status = px.pie(
                    values=status_dist.values,
                    names=status_dist.index,
                    title="ETL Job Status Distribution"
                )
                st.plotly_chart(fig_status, use_container_width=True)
                
            else:
                st.info("No ETL logs available.")
                
        except Exception as e:
            st.error(f"Error loading ETL logs: {e}")

# Footer
st.markdown("---")
st.markdown(
    "**Data Sources:** OpenWeatherMap API, Alpha Vantage API | "
    f"**Last Refresh:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
)

# Auto-refresh mechanism
if auto_refresh:
    import time
    time.sleep(300)  # 5 minutes
    st.rerun()
```