"""
Clickstream Data Producer
Purpose: Generate user clickstream events
"""

from kafka import KafkaProducer
import json
import random
import uuid
from datetime import datetime
import time

class ClickstreamProducer:
    """Generate clickstream events"""
    
    PAGES = ["/home", "/products", "/category/electronics", "/cart", "/checkout", "/account"]
    REFERRERS = ["google.com", "facebook.com", "instagram.com", "direct", "email"]
    
    def __init__(self, bootstrap_servers, topic="clickstream-events"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    
    def generate_click(self):
        """Generate clickstream event"""
        return {
            "click_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "user_id": f"user_{random.randint(1, 500)}",
            "session_id": str(uuid.uuid4()),
            "page_url": random.choice(self.PAGES),
            "referrer": random.choice(self.REFERRERS),
            "device": random.choice(["desktop", "mobile", "tablet"]),
            "browser": random.choice(["Chrome", "Safari", "Firefox", "Edge"]),
            "time_on_page": random.randint(5, 300),
            "scroll_depth": random.randint(10, 100)
        }
    
    def produce(self, rate=20):
        """Produce clickstream events"""
        count = 0
        try:
            while True:
                click = self.generate_click()
                self.producer.send(self.topic, value=click)
                count += 1
                if count % 100 == 0:
                    print(f"Sent {count} clicks")
                time.sleep(1.0 / rate)
        except KeyboardInterrupt:
            print(f"Total clicks: {count}")
        finally:
            self.producer.close()

if __name__ == "__main__":
    producer = ClickstreamProducer(["localhost:9092"])
    producer.produce(rate=20)
