# Project 1: Main and Scheduler Files

## main.py

```python
#!/usr/bin/env python3
"""
Multi-Source ETL Pipeline Main Script
Extracts data from OpenWeatherMap and Alpha Vantage APIs,
transforms it, and loads into SQLite database.
"""

import sys
import os
import logging
from datetime import datetime
import time
import yaml
from dotenv import load_dotenv

# Add src directory to Python path
sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))

from data_collector import DataCollector
from data_transformer import DataTransformer
from database import DatabaseManager

# Load environment variables
load_dotenv()

def setup_logging():
    """Setup logging configuration"""
    os.makedirs('logs', exist_ok=True)
    
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('logs/etl_pipeline.log'),
            logging.StreamHandler(sys.stdout)
        ]
    )
    return logging.getLogger(__name__)

def load_config():
    """Load configuration from YAML file"""
    try:
        with open('config/config.yaml', 'r') as file:
            return yaml.safe_load(file)
    except Exception as e:
        logger.error(f"Error loading config: {e}")
        return None

def run_etl_pipeline():
    """Run the complete ETL pipeline"""
    start_time = time.time()
    logger = logging.getLogger(__name__)
    
    logger.info("Starting ETL pipeline execution")
    
    try:
        # Initialize components
        logger.info("Initializing ETL components")
        collector = DataCollector()
        transformer = DataTransformer()
        db_manager = DatabaseManager()
        
        # Extract data from all sources
        logger.info("Starting data extraction phase")
        raw_data = collector.collect_all_data()
        
        total_records_processed = 0
        
        # Transform and load weather data
        if raw_data['weather']:
            logger.info("Processing weather data")
            weather_df = transformer.transform_weather_data(raw_data['weather'])
            weather_records = db_manager.save_weather_data(weather_df)
            total_records_processed += weather_records
            
            # Log weather ETL job
            db_manager.log_etl_job(
                job_type='weather_data_extraction',
                status='success',
                records_processed=weather_records,
                execution_time=time.time() - start_time
            )
        
        # Transform and load stock data
        if raw_data['stocks']:
            logger.info("Processing stock data")
            stock_df = transformer.transform_stock_data(raw_data['stocks'])
            stock_records = db_manager.save_stock_data(stock_df)
            total_records_processed += stock_records
            
            # Log stock ETL job
            db_manager.log_etl_job(
                job_type='stock_data_extraction',
                status='success',
                records_processed=stock_records,
                execution_time=time.time() - start_time
            )
        
        # Calculate execution time
        execution_time = time.time() - start_time
        
        # Log overall ETL job
        db_manager.log_etl_job(
            job_type='full_etl_pipeline',
            status='success',
            records_processed=total_records_processed,
            execution_time=execution_time
        )
        
        logger.info(f"ETL pipeline completed successfully in {execution_time:.2f} seconds")
        logger.info(f"Total records processed: {total_records_processed}")
        
        return {
            'status': 'success',
            'records_processed': total_records_processed,
            'execution_time': execution_time,
            'message': 'ETL pipeline completed successfully'
        }
        
    except Exception as e:
        execution_time = time.time() - start_time
        error_message = f"ETL pipeline failed: {str(e)}"
        
        logger.error(error_message)
        
        # Log failed job
        try:
            db_manager = DatabaseManager()
            db_manager.log_etl_job(
                job_type='full_etl_pipeline',
                status='failed',
                records_processed=0,
                error_message=str(e),
                execution_time=execution_time
            )
        except Exception as log_error:
            logger.error(f"Error logging failed job: {log_error}")
        
        return {
            'status': 'failed',
            'records_processed': 0,
            'execution_time': execution_time,
            'message': error_message
        }

def validate_api_keys():
    """Validate that required API keys are present"""
    logger = logging.getLogger(__name__)
    
    required_keys = ['OPENWEATHER_API_KEY', 'ALPHA_VANTAGE_API_KEY']
    missing_keys = []
    
    for key in required_keys:
        if not os.getenv(key):
            missing_keys.append(key)
    
    if missing_keys:
        logger.error(f"Missing required API keys: {missing_keys}")
        logger.error("Please set the required API keys in your .env file")
        return False
    
    logger.info("All required API keys are present")
    return True

def cleanup_old_data():
    """Clean up old data from database"""
    logger = logging.getLogger(__name__)
    
    try:
        logger.info("Starting database cleanup")
        db_manager = DatabaseManager()
        db_manager.cleanup_old_data(days=30)  # Keep last 30 days
        logger.info("Database cleanup completed")
        
    except Exception as e:
        logger.error(f"Error during database cleanup: {e}")

def main():
    """Main entry point"""
    # Setup logging
    global logger
    logger = setup_logging()
    
    logger.info("=" * 50)
    logger.info("Multi-Source ETL Pipeline Starting")
    logger.info("=" * 50)
    
    # Load configuration
    config = load_config()
    if not config:
        logger.error("Failed to load configuration. Exiting.")
        sys.exit(1)
    
    # Validate API keys
    if not validate_api_keys():
        logger.error("API key validation failed. Exiting.")
        sys.exit(1)
    
    # Run ETL pipeline
    result = run_etl_pipeline()
    
    # Perform cleanup (optional, runs weekly)
    if datetime.now().weekday() == 0:  # Monday
        cleanup_old_data()
    
    # Exit with appropriate code
    if result['status'] == 'success':
        logger.info("ETL pipeline execution completed successfully")
        sys.exit(0)
    else:
        logger.error("ETL pipeline execution failed")
        sys.exit(1)

if __name__ == "__main__":
    main()
```

## scheduler.py

```python
#!/usr/bin/env python3
"""
ETL Pipeline Scheduler
Schedules the ETL pipeline to run at specified intervals
"""

import schedule
import time
import subprocess
import logging
import os
import sys
from datetime import datetime
import yaml
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def setup_logging():
    """Setup logging for scheduler"""
    os.makedirs('logs', exist_ok=True)
    
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('logs/scheduler.log'),
            logging.StreamHandler(sys.stdout)
        ]
    )
    return logging.getLogger(__name__)

def load_config():
    """Load scheduling configuration"""
    try:
        with open('config/config.yaml', 'r') as file:
            config = yaml.safe_load(file)
            return config.get('scheduling', {})
    except Exception as e:
        logger.error(f"Error loading config: {e}")
        return {}

def run_etl_job():
    """Execute the main ETL script"""
    logger.info("Scheduler triggered ETL pipeline execution")
    
    try:
        # Run the main ETL script
        result = subprocess.run([
            sys.executable, 'main.py'
        ], capture_output=True, text=True, timeout=1800)  # 30 minute timeout
        
        if result.returncode == 0:
            logger.info("ETL pipeline executed successfully via scheduler")
            logger.info(f"Output: {result.stdout}")
        else:
            logger.error("ETL pipeline failed when executed via scheduler")
            logger.error(f"Error output: {result.stderr}")
            
    except subprocess.TimeoutExpired:
        logger.error("ETL pipeline execution timed out (30 minutes)")
    except Exception as e:
        logger.error(f"Error executing ETL pipeline: {e}")

def run_weather_only():
    """Run weather data collection only (more frequent)"""
    logger.info("Running weather-only data collection")
    
    try:
        # Import and run specific weather collection
        sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))
        from data_collector import DataCollector
        from data_transformer import DataTransformer
        from database import DatabaseManager
        
        collector = DataCollector()
        transformer = DataTransformer()
        db_manager = DatabaseManager()
        
        # Collect and process weather data only
        weather_data = collector.fetch_weather_data()
        if weather_data:
            weather_df = transformer.transform_weather_data(weather_data)
            records_saved = db_manager.save_weather_data(weather_df)
            
            db_manager.log_etl_job(
                job_type='weather_only_update',
                status='success',
                records_processed=records_saved
            )
            
            logger.info(f"Weather-only update completed: {records_saved} records")
        
    except Exception as e:
        logger.error(f"Error in weather-only collection: {e}")
        try:
            db_manager = DatabaseManager()
            db_manager.log_etl_job(
                job_type='weather_only_update',
                status='failed',
                error_message=str(e)
            )
        except:
            pass

def run_stock_only():
    """Run stock data collection only (more frequent)"""
    logger.info("Running stock-only data collection")
    
    try:
        # Import and run specific stock collection
        sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))
        from data_collector import DataCollector
        from data_transformer import DataTransformer
        from database import DatabaseManager
        
        collector = DataCollector()
        transformer = DataTransformer()
        db_manager = DatabaseManager()
        
        # Collect and process stock data only
        stock_data = collector.fetch_stock_data()
        if stock_data:
            stock_df = transformer.transform_stock_data(stock_data)
            records_saved = db_manager.save_stock_data(stock_df)
            
            db_manager.log_etl_job(
                job_type='stock_only_update',
                status='success',
                records_processed=records_saved
            )
            
            logger.info(f"Stock-only update completed: {records_saved} records")
        
    except Exception as e:
        logger.error(f"Error in stock-only collection: {e}")
        try:
            db_manager = DatabaseManager()
            db_manager.log_etl_job(
                job_type='stock_only_update',
                status='failed',
                error_message=str(e)
            )
        except:
            pass

def schedule_jobs():
    """Setup scheduled jobs based on configuration"""
    config = load_config()
    
    # Schedule full ETL pipeline (daily)
    schedule.every().day.at("06:00").do(run_etl_job)
    schedule.every().day.at("18:00").do(run_etl_job)
    
    # Schedule weather updates (hourly)
    weather_interval = config.get('weather_interval', 3600) // 60  # Convert to minutes
    schedule.every(weather_interval).minutes.do(run_weather_only)
    
    # Schedule stock updates (every 15 minutes during market hours)
    stock_interval = config.get('stock_interval', 900) // 60  # Convert to minutes
    
    # Market hours scheduling (9 AM to 4 PM EST, Monday to Friday)
    for hour in range(9, 16):
        for minute in range(0, 60, stock_interval):
            schedule.every().monday.at(f"{hour:02d}:{minute:02d}").do(run_stock_only)
            schedule.every().tuesday.at(f"{hour:02d}:{minute:02d}").do(run_stock_only)
            schedule.every().wednesday.at(f"{hour:02d}:{minute:02d}").do(run_stock_only)
            schedule.every().thursday.at(f"{hour:02d}:{minute:02d}").do(run_stock_only)
            schedule.every().friday.at(f"{hour:02d}:{minute:02d}").do(run_stock_only)
    
    # Weekly cleanup
    schedule.every().monday.at("02:00").do(cleanup_database)
    
    logger.info(f"Scheduled jobs:")
    logger.info(f"- Full ETL: Daily at 06:00 and 18:00")
    logger.info(f"- Weather updates: Every {weather_interval} minutes")
    logger.info(f"- Stock updates: Every {stock_interval} minutes during market hours")
    logger.info(f"- Database cleanup: Weekly on Monday at 02:00")

def cleanup_database():
    """Scheduled database cleanup"""
    logger.info("Running scheduled database cleanup")
    
    try:
        sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))
        from database import DatabaseManager
        
        db_manager = DatabaseManager()
        db_manager.cleanup_old_data(days=30)
        logger.info("Scheduled database cleanup completed")
        
    except Exception as e:
        logger.error(f"Error during scheduled database cleanup: {e}")

def main():
    """Main scheduler loop"""
    global logger
    logger = setup_logging()
    
    logger.info("=" * 50)
    logger.info("ETL Pipeline Scheduler Starting")
    logger.info("=" * 50)
    
    # Setup scheduled jobs
    schedule_jobs()
    
    # Run initial ETL job
    logger.info("Running initial ETL job")
    run_etl_job()
    
    logger.info("Scheduler is now running. Press Ctrl+C to stop.")
    
    try:
        while True:
            schedule.run_pending()
            time.sleep(60)  # Check every minute
            
    except KeyboardInterrupt:
        logger.info("Scheduler stopped by user")
    except Exception as e:
        logger.error(f"Scheduler error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
```

## README.md (Project 1)

```markdown
# Public APIs ETL Pipeline and Dashboard

A comprehensive ETL (Extract, Transform, Load) pipeline that collects data from multiple public APIs, processes it, and presents insights through an interactive Streamlit dashboard.

## 🚀 Features

- **Multi-Source Data Collection**: Integrates with OpenWeatherMap and Alpha Vantage APIs
- **Real-time Processing**: Automated data extraction, transformation, and loading
- **Interactive Dashboard**: Streamlit-based visualization with real-time updates
- **Robust Architecture**: Error handling, logging, and data validation
- **Flexible Scheduling**: Configurable update intervals for different data sources
- **Data Storage**: SQLite database with proper schema design

## 📊 Data Sources

### Weather Data (OpenWeatherMap API)
- Current weather conditions for multiple cities
- Temperature, humidity, pressure, wind speed
- Weather descriptions and comfort indices

### Stock Data (Alpha Vantage API)
- Real-time stock prices for major symbols (AAPL, GOOGL, MSFT, etc.)
- Price movements, volume, and volatility metrics
- Historical trend analysis

## 🛠️ Technology Stack

- **Python 3.8+**
- **Streamlit** - Dashboard framework
- **SQLAlchemy** - Database ORM
- **Pandas** - Data manipulation
- **Plotly** - Interactive visualizations
- **Requests** - API communication
- **Schedule** - Job scheduling
- **SQLite** - Local database

## 📋 Prerequisites

1. Python 3.8 or higher
2. OpenWeatherMap API key ([Get it here](https://openweathermap.org/api))
3. Alpha Vantage API key ([Get it here](https://www.alphavantage.co/support/#api-key))

## 🔧 Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/yourusername/public-apis-etl-dashboard.git
   cd public-apis-etl-dashboard
   ```

2. **Create virtual environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Setup environment variables**
   ```bash
   cp .env.example .env
   ```
   
   Edit `.env` and add your API keys:
   ```env
   OPENWEATHER_API_KEY=your_openweather_key_here
   ALPHA_VANTAGE_API_KEY=your_alpha_vantage_key_here
   ```

5. **Create required directories**
   ```bash
   mkdir -p data logs
   ```

## 🚀 Usage

### Manual Execution

1. **Run single ETL job**
   ```bash
   python main.py
   ```

2. **Start the dashboard**
   ```bash
   streamlit run dashboard/streamlit_app.py
   ```

### Automated Scheduling

1. **Start the scheduler**
   ```bash
   python scheduler.py
   ```

The scheduler will:
- Run full ETL pipeline twice daily (6 AM and 6 PM)
- Update weather data every hour
- Update stock data every 15 minutes during market hours
- Perform weekly database cleanup

### Dashboard Features

- **Real-time Data**: Auto-refresh every 5 minutes
- **Interactive Charts**: Temperature trends, stock price movements
- **Multi-location Weather**: Switch between different cities
- **Stock Analysis**: Price changes, volume, volatility metrics
- **ETL Monitoring**: Job logs and success rates

## 📁 Project Structure

```
public-apis-etl-dashboard/
├── src/
│   ├── data_collector.py      # API data collection
│   ├── data_transformer.py    # Data processing and cleaning
│   └── database.py           # Database operations
├── dashboard/
│   └── streamlit_app.py      # Streamlit dashboard
├── config/
│   └── config.yaml           # Configuration settings
├── data/                     # SQLite database storage
├── logs/                     # Application logs
├── main.py                   # Main ETL script
├── scheduler.py              # Job scheduler
├── requirements.txt          # Python dependencies
└── README.md
```

## ⚙️ Configuration

Edit `config/config.yaml` to:
- Add/remove API endpoints
- Configure data collection locations/symbols  
- Adjust scheduling intervals
- Modify database settings

## 📈 Dashboard Screenshots

The dashboard provides:
- Weather condition summaries and trends
- Stock price movements and analysis
- ETL job monitoring and logs
- Real-time data updates

## 🔍 Monitoring

- **Logs**: Check `logs/etl_pipeline.log` and `logs/scheduler.log`
- **Database**: ETL job history stored in `etl_logs` table
- **Dashboard**: Real-time status in the ETL Logs section

## 🚨 Troubleshooting

### Common Issues

1. **API Key Errors**: Verify API keys in `.env` file
2. **Rate Limits**: Alpha Vantage has 5 calls/minute limit on free tier
3. **Database Lock**: Stop scheduler before running manual jobs
4. **Missing Data**: Check logs for API response errors

### Debug Mode

Run with debug logging:
```bash
LOG_LEVEL=DEBUG python main.py
```

## 🔄 Data Flow

1. **Extract**: Collect data from OpenWeatherMap and Alpha Vantage APIs
2. **Transform**: Clean, validate, and enrich the raw data
3. **Load**: Store processed data in SQLite database
4. **Visualize**: Display insights through Streamlit dashboard

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🤝 Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

## 📚 API Documentation

- [OpenWeatherMap API](https://openweathermap.org/api)
- [Alpha Vantage API](https://www.alphavantage.co/documentation/)

## ⭐ Acknowledgments

- OpenWeatherMap for weather data
- Alpha Vantage for financial data  
- Streamlit team for the amazing dashboard framework
```