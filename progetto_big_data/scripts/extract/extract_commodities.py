import yfinance as yf
import boto3
import json
from datetime import datetime

# LocalStack S3 connection configuration
s3_client = boto3.client(
    "s3",
   endpoint_url='http://localstack:4566',
    aws_access_key_id="mock",
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

BUCKET_NAME = "geopolitical-data-lake"

# Mapping commodities to Yahoo Finance tickers as planned
COMMODITIES = {
    "Brent_Oil": "BZ=F",
    "WTI_Oil": "CL=F",
    "Natural_Gas": "NG=F",
    "Wheat": "ZW=F",
    "Corn": "ZC=F",
    "Copper": "HG=F"
}

def download_commodity_prices():
    print("Querying Yahoo Finance API...")
    today_date = datetime.now().strftime("%Y-%m-%d")
    
    combined_data = {}
    
    for name, ticker in COMMODITIES.items():
        print(f"Fetching recent data for: {name} ({ticker})")
        # Fetching the last 5 days of data to ensure we get valid trading prices
        ticker_data = yf.Ticker(ticker)
        history = ticker_data.history(period="5d")
        
        if not history.empty:
            # Get the most recent closing price and day percentage return
            latest_row = history.iloc[-1]
            previous_row = history.iloc[-2] if len(history) > 1 else latest_row
            
            close_price = float(latest_row["Close"])
            daily_return = float(((close_price - previous_row["Close"]) / previous_row["Close"]) * 100)
            
            combined_data[name] = {
                "ticker": ticker,
                "price_close": round(close_price, 2),
                "daily_return_pct": round(daily_return, 4),
                "source": "Yahoo Finance"
            }
    
    # Define the file name and the naming convention path
    file_name = f"commodity_prices_{today_date}.json"
    s3_key = f"data/raw/finance/commodities/date={today_date}/{file_name}"
    
    print(f"Uploading JSON data to LocalStack S3 at path:\n   -> {s3_key}")
    
    # Upload the payload to S3 as a JSON string
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=json.dumps(combined_data, indent=4)
    )
    print("Commodity ingestion completed successfully!")

if __name__ == "__main__":
    download_commodity_prices()