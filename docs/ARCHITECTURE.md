# Architecture Documentation

## System Overview

The Real-Time E-Commerce Analytics Pipeline is a high-throughput, low-latency streaming platform that processes e-commerce events in real-time to generate actionable insights for sales and customer behavior.

## Architecture Diagram

```mermaid
graph TB
    subgraph "Event Generation"
        A1[E-Commerce Website]
        A2[Mobile App]
        A3[API Events]
    end
    
    subgraph "Event Streaming - Kafka/MSK"
        B1[ecommerce-events Topic]
        B2[sales-events Topic]
        B3[clickstream-events Topic]
    end
    
    subgraph "Stream Processing - Spark on EMR"
        C1[Real-Time Sales Analytics]
        C2[Customer Behavior Analysis]
        C3[Product Recommendations]
    end
    
    subgraph "Storage Layer"
        D1[S3 Data Lake<br/>Parquet Files]
        D2[DynamoDB<br/>Real-Time Queries]
    end
    
    subgraph "Consumption"
        E1[Streamlit Dashboard]
        E2[BI Tools]
        E3[Alert System]
    end
    
    A1 & A2 & A3 --> B1 & B2 & B3
    B1 & B2 & B3 --> C1 & C2 & C3
    C1 & C2 & C3 --> D1 & D2
    D1 & D2 --> E1 & E2 & E3
```

## Data Flow

### Event Flow
1. **Event Generation**: Web/mobile apps generate events
2. **Kafka Ingestion**: Events published to Kafka topics  
3. **Stream Processing**: Spark Streaming consumes and processes
4. **Storage**: Results written to S3 and DynamoDB
5. **Visualization**: Dashboards query DynamoDB for real-time display

### Latency Profile
- **Event to Kafka**: < 100ms
- **Kafka to Spark**: < 1s
- **Spark Processing**: 2-3s (5-min windows)
- **Write to Storage**: < 1s
- **Dashboard Update**: 5s refresh interval
- **Total**: < 5s end-to-end

## Component Details

### Kafka Topics
- **ecommerce-events**: All user interaction events (10 partitions)
- **sales-events**: Purchase transactions (5 partitions)
- **clickstream-events**: Page navigation (15 partitions)

### Spark Streaming Jobs
- **realtime_sales.py**: Sales metrics with windowed aggregations
- **customer_behavior.py**: Cart abandonment, conversion funnel 
- **product_recommendations.py**: Real-time recommendations

### Storage Strategy
- **S3**: Long-term analytical storage (Parquet, partitioned by date/category)
- **DynamoDB**: Low-latency queries for dashboards

## Scaling & Performance

### Horizontal Scaling
- **Kafka**: 10-15 partitions per topic for parallelism
- **EMR**: 2-5 core nodes with auto-scaling
- **DynamoDB**: On-demand capacity

### Performance Optimizations
- Kafka compression (Snappy)
- Spark micro-batching (5-second intervals)
- Checkpointing to S3 for fault tolerance
- Watermarking for late data handling (10-min tolerance)

## Monitoring

- CloudWatch metrics for EMR cluster health
- Kafka lag monitoring
- Spark job metrics (processing rate, latency)
- Custom business metrics (revenue/min, conversion rate)

## Cost Optimization

- EMR auto-termination after idle period
- Spot instances for EMR task nodes
- S3 lifecycle policies (move to Glacier after 90 days)  
- DynamoDB on-demand vs provisioned pricing
