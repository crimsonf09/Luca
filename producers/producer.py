import json 
import time
import yfinance as yf

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    )

ticker = yf.Ticker("BTC-USD")

while True:
    price = ticker.fast_info["lastPrice"]
    data = {
        "symbol": "BTC-USD",
        "price": float(price)
    }
    producer.send("market_prices", data)
    print(data)
    time.sleep(5)