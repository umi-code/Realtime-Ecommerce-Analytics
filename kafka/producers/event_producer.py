"""
Real-Time E-Commerce Event Producer
Purpose: Generate realistic e-commerce events and stream to Kafka
Author: Data Engineering Team
"""

from kafka import KafkaProducer
import json
import time
import random
import uuid
from datetime import datetime
from typing import Dict, List
import argparse
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ECommerceEventProducer:
    """Generate and stream e-commerce events to Kafka"""
    
    # Sample product catalog
    PRODUCTS = [
        {"id": "P001", "name": "Wireless Headphones", "category": "Electronics", "price": 79.99},
        {"id": "P002", "name": "Smart Watch", "category": "Electronics", "price": 299.99},
        {"id": "P003", "name": "Running Shoes", "category": "Sports", "price": 89.99},
        {"id": "P004", "name": "Yoga Mat", "category": "Sports", "price": 29.99},
        {"id": "P005", "name": "Coffee Maker", "category": "Home", "price": 129.99},
        {"id": "P006", "name": "Backpack", "category": "Fashion", "price": 49.99},
        {"id": "P007", "name": "Laptop Stand", "category": "Electronics", "price": 39.99},
        {"id": "P008", "name": "Water Bottle", "category": "Sports", "price": 19.99},
        {"id": "P009", "name": "Desk Lamp", "category": "Home", "price": 45.99},
        {"id": "P010", "name": "Phone Case", "category": "Electronics", "price": 14.99},
    ]
    
    EVENT_TYPES = [
        "page_view",
        "search",
        "add_to_cart",
        "remove_from_cart",
        "checkout_initiated",
        "purchase_completed",
        "product_review"
    ]
    
    DEVICES = ["desktop", "mobile", "tablet"]
    LOCATIONS = [
        {"city": "New York", "country": "USA"},
        {"city": "Los Angeles", "country": "USA"},
        {"city": "London", "country": "UK"},
        {"city": "Tokyo", "country": "Japan"},
        {"city": "Mumbai", "country": "India"},
    ]
    
    def __init__(self, bootstrap_servers: List[str], topic: str):
        """
        Initialize event producer
        
        Args:
            bootstrap_servers: List of Kafka broker addresses
            topic: Kafka topic name
        """
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        # Maintain user sessions
        self.active_sessions = {}
        
        logger.info(f"Producer initialized for topic: {topic}")
    
    def generate_event(self, event_type: str = None) -> Dict:
        """
        Generate a single e-commerce event
        
        Args:
            event_type: Type of event to generate (random if None)
            
        Returns:
            Event dictionary
        """
        # Select event type
        if event_type is None:
            event_type = random.choice(self.EVENT_TYPES)
        
        # Generate or reuse user/session
        user_id = f"user_{random.randint(1, 1000)}"
        
        if user_id in self.active_sessions and random.random() < 0.7:
            session_id = self.active_sessions[user_id]
        else:
            session_id = str(uuid.uuid4())
            self.active_sessions[user_id] = session_id
        
        # Select product
        product = random.choice(self.PRODUCTS)
        
        # Build event
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "timestamp": datetime.now().isoformat(),
            "user_id": user_id,
            "session_id": session_id,
            "product_id": product["id"],
            "product_name": product["name"],
            "category": product["category"],
            "price": product["price"],
            "device": random.choice(self.DEVICES),
            "location": random.choice(self.LOCATIONS)
        }
        
        # Add event-specific fields
        if event_type == "add_to_cart":
            event["quantity"] = random.randint(1, 5)
        elif event_type == "purchase_completed":
            event["quantity"] = random.randint(1, 3)
            event["total_amount"] = event["price"] * event["quantity"]
            event["payment_method"] = random.choice(["credit_card", "paypal", "debit_card"])
        elif event_type == "product_review":
            event["rating"] = random.randint(1, 5)
            event["review_text"] = "Sample review text"
        elif event_type == "search":
            event["search_query"] = random.choice(["headphones", "shoes", "watch", "backpack"])
        
        return event
    
    def send_event(self, event: Dict) -> None:
        """
        Send event to Kafka
        
        Args:
            event: Event dictionary
        """
        try:
            # Use user_id as partition key for session affinity
            future = self.producer.send(
                self.topic,
                key=event["user_id"],
                value=event
            )
            
            # Wait for send to complete
            future.get(timeout=10)
            
            logger.debug(f"Sent event: {event['event_type']} - {event['event_id']}")
            
        except Exception as e:
            logger.error(f"Error sending event: {str(e)}")
    
    def produce_events(
        self,
        rate: int = 10,
        duration: int = None,
        event_type: str = None
    ):
        """
        Continuously produce events at specified rate
        
        Args:
            rate: Events per second
            duration: Duration in seconds (infinite if None)
            event_type: Specific event type (random if None)
        """
        logger.info(f"Starting event production: {rate} events/sec")
        
        events_sent = 0
        start_time = time.time()
        
        try:
            while True:
                # Check duration
                if duration and (time.time() - start_time) > duration:
                    break
                
                # Generate and send event
                event = self.generate_event(event_type)
                self.send_event(event)
                
                events_sent += 1
                
                # Log progress every 100 events
                if events_sent % 100 == 0:
                    elapsed = time.time() - start_time
                    actual_rate = events_sent / elapsed if elapsed > 0 else 0
                    logger.info(
                        f"Sent {events_sent} events | "
                        f"Rate: {actual_rate:.2f} events/sec"
                    )
                
                # Sleep to maintain rate
                time.sleep(1.0 / rate)
        
        except KeyboardInterrupt:
            logger.info("Production stopped by user")
        
        finally:
            self.producer.flush()
            self.producer.close()
            
            elapsed = time.time() - start_time
            logger.info(
                f"Total events sent: {events_sent} in {elapsed:.2f} seconds"
            )
    
    def close(self):
        """Close producer connection"""
        self.producer.close()
        logger.info("Producer closed")


def main():
    """Main execution"""
    parser = argparse.ArgumentParser(description='E-Commerce Event Producer')
    parser.add_argument(
        '--bootstrap-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers (comma-separated)'
    )
    parser.add_argument(
        '--topic',
        default='ecommerce-events',
        help='Kafka topic name'
    )
    parser.add_argument(
        '--rate',
        type=int,
        default=10,
        help='Events per second'
    )
    parser.add_argument(
        '--duration',
        type=int,
        help='Duration in seconds (infinite if not specified)'
    )
    parser.add_argument(
        '--event-type',
        choices=ECommerceEventProducer.EVENT_TYPES,
        help='Specific event type to generate'
    )
    
    args = parser.parse_args()
    
    # Parse bootstrap servers
    servers = args.bootstrap_servers.split(',')
    
    # Create producer
    producer = ECommerceEventProducer(servers, args.topic)
    
    # Start producing
    producer.produce_events(
        rate=args.rate,
        duration=args.duration,
        event_type=args.event_type
    )


if __name__ == "__main__":
    main()
