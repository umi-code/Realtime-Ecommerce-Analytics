# Real-Time E-Commerce Analytics - GitHub Description

## 250-Word Project Description

A high-performance real-time analytics platform processing 10,000+ e-commerce events per second using **Apache Kafka** and **Spark Streaming** on **AWS EMR**. This production-grade system delivers instant insights into sales trends and customer behavior with end-to-end latency under 5 seconds.

The platform leverages **AWS MSK** (Managed Streaming for Kafka) for event streaming across three topic categories: customer interactions, sales transactions, and clickstream data. **Apache Spark Streaming** on EMR processes events through windowed aggregations, calculating real-time metrics including revenue per minute, cart abandonment rates, conversion funnels, and session analytics.

**Event producers** generate realistic e-commerce data simulating page views, product searches, cart actions, and purchases with configurable throughput rates. The streaming jobs implement sophisticated analytics including customer segmentation, high-value customer detection, product performance tracking, and real-time recommendation generation.

Results are dual-written to **S3 Data Lake** for historical analysis and **DynamoDB** for sub-second dashboard queries. An interactive **Streamlit dashboard** visualizes live metrics with auto-refresh, displaying revenue trends, top products, geographic sales distribution, and customer activity feeds.

Infrastructure deployment uses **Terraform**, provisioning VPC networking, auto-scaling EMR clusters (2-5 nodes), MSK Kafka clusters with 10-15 partitions, and supporting AWS services. The system includes comprehensive monitoring via CloudWatch, automated alerting, and cost optimization through spot instances and auto-termination policies.

Built with Python, PySpark, and HCL, the codebase demonstrates enterprise-scale stream processing, fault-tolerant architecture with checkpointing, exactly-once semantics, and late-data handling through watermarking—ideal for showcasing expertise in modern real-time data engineering.

**Tech Stack**: Apache Kafka | Spark Streaming | AWS EMR | AWS MSK | S3 | DynamoDB | Terraform | Python | PySpark | Streamlit
