# Public APIs ETL Pipeline and Dashboard - Project Files

## requirements.txt

```txt
streamlit==1.28.1
pandas==2.1.3
requests==2.31.0
sqlalchemy==2.0.23
sqlite3
plotly==5.17.0
schedule==1.2.0
python-dotenv==1.0.0
pyyaml==6.0.1
alpha-vantage==2.3.1
pytz==2023.3
numpy==1.25.2
```

## .env.example

```env
# API Keys
OPENWEATHER_API_KEY=your_openweather_api_key_here
ALPHA_VANTAGE_API_KEY=your_alpha_vantage_api_key_here

# Database Configuration
DATABASE_URL=sqlite:///data/etl_data.db

# Logging
LOG_LEVEL=INFO

# Update Intervals (in minutes)
WEATHER_UPDATE_INTERVAL=60
STOCK_UPDATE_INTERVAL=15
NEWS_UPDATE_INTERVAL=30
```

## .gitignore

```gitignore
# Environment variables
.env

# Data files
data/*.db
data/*.csv
data/*.json

# Logs
logs/*.log

# Python
__pycache__/
*.py[cod]
*$py.class
*.so
.Python
build/
develop-eggs/
dist/
downloads/
eggs/
.eggs/
lib/
lib64/
parts/
sdist/
var/
wheels/
pip-wheel-metadata/
share/python-wheels/
*.egg-info/
.installed.cfg
*.egg
MANIFEST

# Virtual environments
venv/
env/
ENV/

# IDE
.vscode/
.idea/
*.swp
*.swo

# OS
.DS_Store
Thumbs.db
```

## config/config.yaml

```yaml
apis:
  openweather:
    base_url: "https://api.openweathermap.org/data/2.5"
    endpoints:
      current: "/weather"
      forecast: "/forecast"
    locations:
      - name: "New York"
        lat: 40.7128
        lon: -74.0060
      - name: "London"
        lat: 51.5074
        lon: -0.1278
      - name: "Tokyo"
        lat: 35.6762
        lon: 139.6503
  
  alpha_vantage:
    base_url: "https://www.alphavantage.co/query"
    functions:
      - "TIME_SERIES_DAILY"
      - "TIME_SERIES_INTRADAY"
    symbols:
      - "AAPL"
      - "GOOGL"
      - "MSFT"
      - "TSLA"
      - "AMZN"

database:
  url: "sqlite:///data/etl_data.db"
  tables:
    weather: "weather_data"
    stocks: "stock_data"
    etl_logs: "etl_logs"

dashboard:
  title: "Multi-Source Data Dashboard"
  refresh_interval: 300  # 5 minutes
  page_config:
    layout: "wide"
    initial_sidebar_state: "expanded"

logging:
  level: "INFO"
  format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
  file: "logs/etl_pipeline.log"

scheduling:
  weather_interval: 3600  # 1 hour in seconds
  stock_interval: 900     # 15 minutes in seconds
```