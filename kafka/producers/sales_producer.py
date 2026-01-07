"""
Sales Transaction Producer
Purpose: Generate realistic sales transaction events
"""

from kafka import KafkaProducer
import json
import random
import uuid
from datetime import datetime
import time
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SalesProducer:
    """Generate sales transaction events"""
    
    PAYMENT_METHODS = ["credit_card", "paypal", "debit_card", "apple_pay", "google_pay"]
    
    def __init__(self, bootstrap_servers, topic="sales-events"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    
    def generate_sale(self):
        """Generate a sale transaction"""
        return {
            "transaction_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "customer_id": f"customer_{random.randint(1, 1000)}",
            "total_amount": round(random.uniform(20, 500), 2),
            "items_count": random.randint(1, 10),
            "payment_method": random.choice(self.PAYMENT_METHODS),
            "status": random.choices(
                ["completed", "pending", "failed"],
                weights=[0.90, 0.08, 0.02]
            )[0],
            "shipping_cost": round(random.uniform(0, 15), 2),
            "tax_amount": round(random.uniform(5, 40), 2)
        }
    
    def produce(self, rate=5, duration=None):
        """Produce sales events"""
        logger.info(f"Starting sales producer: {rate} events/sec")
        start = time.time()
        count = 0
        
        try:
            while True:
                if duration and (time.time() - start) > duration:
                    break
                
                sale = self.generate_sale()
                self.producer.send(self.topic, value=sale)
                count += 1
                
                if count % 50 == 0:
                    logger.info(f"Sent {count} sales events")
                
                time.sleep(1.0 / rate)
        except KeyboardInterrupt:
            logger.info("Stopped by user")
        finally:
            self.producer.close()
            logger.info(f"Total sales events: {count}")


if __name__ == "__main__":
    producer = SalesProducer(["localhost:9092"])
    producer.produce(rate=5)
