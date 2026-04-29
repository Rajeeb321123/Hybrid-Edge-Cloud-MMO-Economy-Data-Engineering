import json
import time
import random
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging for debugging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def create_producer():
    """Initializes and returns a Kafka Producer with error handling."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            # Ensure data is serialized to JSON bytes
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Defensive Engineering: Retry sending if the broker hiccups
            retries=5, 
            acks='all' # Ensures the broker received the message before continuing
        )
        logging.info("Successfully connected to local Kafka broker.")
        return producer
    except KafkaError as e:
        logging.error(f"Failed to connect to Kafka: {e}")
        return None

def generate_telemetry():
    """Simulates a single player or NPC action in the economy."""
    return {
        "event_id": f"evt_{random.randint(100000, 999999)}",
        "timestamp": time.time(),
        "star_system": random.choice(["Alpha Centauri", "Sirius", "Vega", "Orion", "Cygnus"]),
        "action": random.choice(["extract", "trade", "consume", "manufacture"]),
        "commodity": random.choice(["fuel", "metals", "food", "tech"]),
        "quantity": round(random.uniform(10.0, 500.0), 2)
    }

if __name__ == "__main__":
    producer = create_producer()
    if not producer:
        exit(1)

    topic_name = 'economy_telemetry'
    logging.info(f"Starting telemetry generation. Press Ctrl+C to stop.")

    try:
        while True:
            event = generate_telemetry()
            # Send asynchronously
            producer.send(topic_name, value=event)
            
            # Print every 50th event to the console so you can see it working
            if random.randint(1, 50) == 1:
                logging.info(f"Sent sample event: {event['action']} {event['quantity']} {event['commodity']} in {event['star_system']}")
            
            # Sleep briefly to simulate high (but manageable) velocity
            time.sleep(0.05) 
            
    except KeyboardInterrupt:
        logging.info("Shutting down producer gracefully...")
    finally:
        producer.flush() # Ensure all pending messages are sent before closing
        producer.close()