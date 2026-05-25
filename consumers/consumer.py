import json
import psycopg2

from kafka import KafkaConsumer

conn = psycopg2.connect(
    host="localhost",
    database="marketdb",
    user="admin",
    password="admin"
)

cur = conn.cursor()

consumer = KafkaConsumer(
    "market_prices",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

for message in consumer:

    data = message.value

    cur.execute(
        """
        INSERT INTO market_prices(symbol, price, timestamp)
        VALUES(%s, %s, NOW())
        """,
        (
            data["symbol"],
            data["price"]
        )
    )

    conn.commit()

    print("Inserted:", data)