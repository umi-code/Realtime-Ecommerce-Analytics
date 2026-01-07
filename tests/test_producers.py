"""
Test Event Producer
"""

import pytest
from kafka.producers.event_producer import ECommerceEventProducer


def test_event_generation():
    """Test event generation"""
    producer = ECommerceEventProducer(["localhost:9092"], "test-topic")
    
    event = producer.generate_event("page_view")
    
    assert event["event_type"] == "page_view"
    assert "event_id" in event
    assert "user_id" in event
    assert "timestamp" in event


def test_purchase_event():
    """Test purchase event has required fields"""
    producer = ECommerceEventProducer(["localhost:9092"], "test-topic")
    
    event = producer.generate_event("purchase_completed")
    
    assert "total_amount" in event
    assert "quantity" in event
    assert "payment_method" in event
