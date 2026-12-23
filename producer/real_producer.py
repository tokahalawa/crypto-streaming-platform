import json
import time
import websocket
from kafka import KafkaProducer

# Connect to Kafka (exposed on host port 29092)
producer = KafkaProducer(
    bootstrap_servers='localhost:29092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Binance WebSocket stream for live trades (BTC, ETH, SOL)
BINANCE_WS_URL = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade"

def on_message(ws, message):
    try:
        # Parse incoming JSON payload
        payload = json.loads(message)
        data = payload.get("data", {})
        
        # Normalize fields to match the target schema
        trade_event = {
            "trade_id": int(data["t"]),
            "symbol": str(data["s"]),
            "price": float(data["p"]),
            "timestamp": float(data["T"]) / 1000.0
        }
        
        # Publish event to the Kafka topic
        producer.send('crypto-trades', trade_event)
        print(f"Live: {trade_event}")
        
    except Exception as e:
        # Skip malformed or incomplete messages without stopping the stream
        print(f"Skip: {e}")

def on_error(ws, error):
    # Log WebSocket connection errors
    print(f"WS Error: {error}")

def on_open(ws):
    # Confirm connection and start of live streaming
    print("Connected to Binance! Streaming real live data... 🚀")

if __name__ == "__main__":
    # Initialize and run the WebSocket client continuously
    ws = websocket.WebSocketApp(
        BINANCE_WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error
    )
    ws.run_forever()