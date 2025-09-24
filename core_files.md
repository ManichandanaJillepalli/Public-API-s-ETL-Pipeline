# Project 1: Core Python Files

## src/data_collector.py

```python
import requests
import pandas as pd
import logging
from datetime import datetime, timedelta
import os
from typing import Dict, List, Optional
import yaml
from dotenv import load_dotenv

load_dotenv()

class DataCollector:
    def __init__(self, config_path: str = "config/config.yaml"):
        with open(config_path, 'r') as file:
            self.config = yaml.safe_load(file)
        
        self.openweather_api_key = os.getenv('OPENWEATHER_API_KEY')
        self.alpha_vantage_api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
        
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)

    def fetch_weather_data(self) -> List[Dict]:
        """Fetch current weather data for configured locations"""
        weather_data = []
        
        for location in self.config['apis']['openweather']['locations']:
            try:
                url = f"{self.config['apis']['openweather']['base_url']}/weather"
                params = {
                    'lat': location['lat'],
                    'lon': location['lon'],
                    'appid': self.openweather_api_key,
                    'units': 'metric'
                }
                
                response = requests.get(url, params=params, timeout=10)
                response.raise_for_status()
                
                data = response.json()
                
                weather_record = {
                    'timestamp': datetime.now().isoformat(),
                    'location_name': location['name'],
                    'latitude': location['lat'],
                    'longitude': location['lon'],
                    'temperature': data['main']['temp'],
                    'feels_like': data['main']['feels_like'],
                    'humidity': data['main']['humidity'],
                    'pressure': data['main']['pressure'],
                    'weather_main': data['weather'][0]['main'],
                    'weather_description': data['weather'][0]['description'],
                    'wind_speed': data.get('wind', {}).get('speed', 0),
                    'wind_direction': data.get('wind', {}).get('deg', 0),
                    'cloudiness': data.get('clouds', {}).get('all', 0),
                    'visibility': data.get('visibility', 0),
                    'country': data['sys']['country']
                }
                
                weather_data.append(weather_record)
                self.logger.info(f"Weather data collected for {location['name']}")
                
            except requests.exceptions.RequestException as e:
                self.logger.error(f"Error fetching weather data for {location['name']}: {e}")
            except KeyError as e:
                self.logger.error(f"Missing key in weather data: {e}")
        
        return weather_data

    def fetch_stock_data(self) -> List[Dict]:
        """Fetch stock data for configured symbols"""
        stock_data = []
        
        for symbol in self.config['apis']['alpha_vantage']['symbols']:
            try:
                url = self.config['apis']['alpha_vantage']['base_url']
                params = {
                    'function': 'TIME_SERIES_INTRADAY',
                    'symbol': symbol,
                    'interval': '5min',
                    'apikey': self.alpha_vantage_api_key,
                    'outputsize': 'compact'
                }
                
                response = requests.get(url, params=params, timeout=15)
                response.raise_for_status()
                
                data = response.json()
                
                if 'Error Message' in data:
                    self.logger.error(f"API Error for {symbol}: {data['Error Message']}")
                    continue
                
                if 'Note' in data:
                    self.logger.warning(f"API Rate limit reached: {data['Note']}")
                    continue
                
                time_series = data.get('Time Series (5min)', {})
                
                # Get the latest data point
                if time_series:
                    latest_time = max(time_series.keys())
                    latest_data = time_series[latest_time]
                    
                    stock_record = {
                        'timestamp': datetime.now().isoformat(),
                        'symbol': symbol,
                        'data_timestamp': latest_time,
                        'open_price': float(latest_data['1. open']),
                        'high_price': float(latest_data['2. high']),
                        'low_price': float(latest_data['3. low']),
                        'close_price': float(latest_data['4. close']),
                        'volume': int(latest_data['5. volume'])
                    }
                    
                    stock_data.append(stock_record)
                    self.logger.info(f"Stock data collected for {symbol}")
                
            except requests.exceptions.RequestException as e:
                self.logger.error(f"Error fetching stock data for {symbol}: {e}")
            except (KeyError, ValueError) as e:
                self.logger.error(f"Error parsing stock data for {symbol}: {e}")
        
        return stock_data

    def fetch_news_data(self) -> List[Dict]:
        """Fetch news headlines from News API (optional - requires News API key)"""
        # This would require a News API key - simplified version
        # You can integrate with NewsAPI.org or other news sources
        news_data = []
        
        try:
            # Example using a free news RSS feed or API
            # This is a placeholder - implement based on your chosen news source
            sample_news = [
                {
                    'timestamp': datetime.now().isoformat(),
                    'title': 'Sample News Title 1',
                    'description': 'Sample news description',
                    'source': 'Sample Source',
                    'category': 'technology',
                    'sentiment': 'neutral'
                }
            ]
            news_data.extend(sample_news)
            self.logger.info(f"News data collected: {len(news_data)} articles")
            
        except Exception as e:
            self.logger.error(f"Error fetching news data: {e}")
        
        return news_data

    def collect_all_data(self) -> Dict[str, List[Dict]]:
        """Collect data from all configured sources"""
        self.logger.info("Starting data collection from all sources")
        
        all_data = {
            'weather': self.fetch_weather_data(),
            'stocks': self.fetch_stock_data(),
            'news': self.fetch_news_data()
        }
        
        self.logger.info(f"Data collection completed. "
                        f"Weather: {len(all_data['weather'])}, "
                        f"Stocks: {len(all_data['stocks'])}, "
                        f"News: {len(all_data['news'])}")
        
        return all_data
```

## src/data_transformer.py

```python
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import logging
from typing import Dict, List, Any

class DataTransformer:
    def __init__(self):
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)

    def transform_weather_data(self, weather_data: List[Dict]) -> pd.DataFrame:
        """Transform and clean weather data"""
        if not weather_data:
            return pd.DataFrame()
        
        try:
            df = pd.DataFrame(weather_data)
            
            # Convert timestamp to datetime
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            
            # Add derived features
            df['temp_category'] = df['temperature'].apply(self._categorize_temperature)
            df['humidity_level'] = df['humidity'].apply(self._categorize_humidity)
            df['pressure_trend'] = df['pressure'].apply(self._categorize_pressure)
            
            # Calculate comfort index (simplified)
            df['comfort_index'] = self._calculate_comfort_index(
                df['temperature'], df['humidity'], df['wind_speed']
            )
            
            # Round numerical values
            numerical_columns = ['temperature', 'feels_like', 'wind_speed', 'comfort_index']
            df[numerical_columns] = df[numerical_columns].round(2)
            
            self.logger.info(f"Weather data transformed: {len(df)} records")
            return df
            
        except Exception as e:
            self.logger.error(f"Error transforming weather data: {e}")
            return pd.DataFrame()

    def transform_stock_data(self, stock_data: List[Dict]) -> pd.DataFrame:
        """Transform and clean stock data"""
        if not stock_data:
            return pd.DataFrame()
        
        try:
            df = pd.DataFrame(stock_data)
            
            # Convert timestamps to datetime
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            df['data_timestamp'] = pd.to_datetime(df['data_timestamp'])
            
            # Calculate additional metrics
            df['price_range'] = df['high_price'] - df['low_price']
            df['price_change'] = df['close_price'] - df['open_price']
            df['price_change_percent'] = (df['price_change'] / df['open_price']) * 100
            
            # Categorize price movements
            df['movement_category'] = df['price_change_percent'].apply(self._categorize_price_movement)
            
            # Calculate volatility (simplified)
            df['volatility'] = (df['price_range'] / df['close_price']) * 100
            
            # Round numerical values
            numerical_columns = ['open_price', 'high_price', 'low_price', 'close_price',
                               'price_change', 'price_change_percent', 'volatility']
            df[numerical_columns] = df[numerical_columns].round(4)
            
            self.logger.info(f"Stock data transformed: {len(df)} records")
            return df
            
        except Exception as e:
            self.logger.error(f"Error transforming stock data: {e}")
            return pd.DataFrame()

    def transform_news_data(self, news_data: List[Dict]) -> pd.DataFrame:
        """Transform and clean news data"""
        if not news_data:
            return pd.DataFrame()
        
        try:
            df = pd.DataFrame(news_data)
            
            # Convert timestamp to datetime
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            
            # Clean text data
            df['title'] = df['title'].str.strip()
            df['description'] = df['description'].str.strip()
            
            # Add text length features
            df['title_length'] = df['title'].str.len()
            df['description_length'] = df['description'].str.len()
            
            # Categorize by title length
            df['title_length_category'] = df['title_length'].apply(self._categorize_text_length)
            
            self.logger.info(f"News data transformed: {len(df)} records")
            return df
            
        except Exception as e:
            self.logger.error(f"Error transforming news data: {e}")
            return pd.DataFrame()

    def _categorize_temperature(self, temp: float) -> str:
        """Categorize temperature into ranges"""
        if temp < 0:
            return "Freezing"
        elif temp < 10:
            return "Cold"
        elif temp < 20:
            return "Cool"
        elif temp < 30:
            return "Warm"
        else:
            return "Hot"

    def _categorize_humidity(self, humidity: float) -> str:
        """Categorize humidity levels"""
        if humidity < 30:
            return "Low"
        elif humidity < 60:
            return "Moderate"
        else:
            return "High"

    def _categorize_pressure(self, pressure: float) -> str:
        """Categorize atmospheric pressure"""
        if pressure < 1000:
            return "Low"
        elif pressure < 1020:
            return "Normal"
        else:
            return "High"

    def _calculate_comfort_index(self, temp: pd.Series, humidity: pd.Series, wind: pd.Series) -> pd.Series:
        """Calculate a simplified comfort index"""
        # Simplified comfort calculation
        comfort = 100 - abs(temp - 22) * 2 - abs(humidity - 50) * 0.5 - wind * 2
        return np.clip(comfort, 0, 100)

    def _categorize_price_movement(self, change_percent: float) -> str:
        """Categorize stock price movements"""
        if change_percent < -2:
            return "Strong Decline"
        elif change_percent < -0.5:
            return "Decline"
        elif change_percent < 0.5:
            return "Stable"
        elif change_percent < 2:
            return "Growth"
        else:
            return "Strong Growth"

    def _categorize_text_length(self, length: int) -> str:
        """Categorize text by length"""
        if length < 50:
            return "Short"
        elif length < 100:
            return "Medium"
        else:
            return "Long"

    def create_summary_statistics(self, df: pd.DataFrame, data_type: str) -> Dict[str, Any]:
        """Create summary statistics for the dataset"""
        if df.empty:
            return {}
        
        summary = {
            'record_count': len(df),
            'latest_update': df['timestamp'].max().isoformat() if 'timestamp' in df.columns else None,
            'data_type': data_type
        }
        
        # Add data-specific summaries
        if data_type == 'weather':
            summary.update({
                'avg_temperature': df['temperature'].mean() if 'temperature' in df.columns else None,
                'avg_humidity': df['humidity'].mean() if 'humidity' in df.columns else None,
                'locations_count': df['location_name'].nunique() if 'location_name' in df.columns else None
            })
        elif data_type == 'stocks':
            summary.update({
                'symbols_count': df['symbol'].nunique() if 'symbol' in df.columns else None,
                'avg_price_change': df['price_change_percent'].mean() if 'price_change_percent' in df.columns else None,
                'total_volume': df['volume'].sum() if 'volume' in df.columns else None
            })
        
        return summary
```