# Real-Time E-Commerce Analytics Pipeline

A production-grade real-time analytics platform using **Apache Kafka** and **Spark Streaming** on **AWS EMR**, processing millions of e-commerce events to deliver instant sales and customer behavior insights.

## 🏗️ Architecture Overview

This project demonstrates enterprise-scale real-time stream processing for e-commerce analytics:

```
┌──────────────────────┐
│  E-Commerce Website  │
│  (Event Generators)  │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│    Kafka Producers    │
│  (Page Views, Sales,  │
│   Cart Events, etc.)  │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│   AWS MSK (Kafka)    │
│   Topics: events,    │
│   sales, clickstream │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  Spark Streaming on  │
│      AWS EMR         │
│  (Real-time ETL)     │
└─────┬────────┬───────┘
      │        │
      ▼        ▼
┌─────────┐ ┌──────────┐
│   S3    │ │ DynamoDB │
│ (Archive)│ │ (Queries)│
└─────────┘ └────┬─────┘
                 │
                 ▼
         ┌───────────────┐
         │   Streamlit   │
         │   Dashboard   │
         └───────────────┘
```

## 🚀 Key Features

- **High Throughput**: Process 10,000+ events per second
- **Low Latency**: End-to-end processing < 5 seconds
- **Real-Time Dashboards**: Live sales metrics and customer insights
- **Scalable Infrastructure**: AWS EMR auto-scaling
- **Event Types**: Page views, searches, cart actions, purchases, reviews
- **Analytics**: Sales trends, customer behavior, product recommendations
- **Monitoring**: CloudWatch metrics and custom alerts

## 📁 Project Structure

```
realtime-ecommerce-analytics/
├── README.md
├── requirements.txt
├── .gitignore
├── infrastructure/
│   ├── terraform/               # AWS infrastructure as code
│   │   ├── main.tf
│   │   ├── emr.tf
│   │   ├── msk.tf
│   │   └── variables.tf
│   └── cloudformation/
│       └── stack.yaml
├── kafka/
│   ├── producers/               # Event generators
│   │   ├── event_producer.py
│   │   ├── sales_producer.py
│   │   └── clickstream_producer.py
│   ├── consumers/
│   │   └── test_consumer.py
│   └── config/
│       └── kafka_config.yaml
├── spark/
│   ├── streaming/               # Spark Streaming jobs
│   │   ├── realtime_sales.py
│   │   ├── customer_behavior.py
│   │   └── product_recommendations.py
│   ├── batch/
│   │   └── historical_analysis.py
│   └── utils/
│       └── spark_utils.py
├── dashboards/
│   ├── streamlit_dashboard.py   # Real-time dashboard
│   └── templates/
│       └── analytics.html
├── data/
│   ├── schemas/
│   │   ├── event_schema.json
│   │   └── sales_schema.json
│   └── sample/
│       └── sample_events.json
├── monitoring/
│   ├── cloudwatch_setup.py
│   └── alerts.yaml
└── docs/
    ├── ARCHITECTURE.md
    ├── SETUP.md
    └── AWS_DEPLOYMENT.md
```

## 🔧 Technology Stack

- **Streaming**: Apache Kafka (AWS MSK)
- **Processing**: Apache Spark 3.x (AWS EMR)
- **Storage**: AWS S3, DynamoDB
- **Infrastructure**: AWS (EMR, MSK, VPC, IAM)
- **Dashboards**: Streamlit, Plotly
- **Monitoring**: AWS CloudWatch
- **IaC**: Terraform, CloudFormation
- **Languages**: Python 3.9+, PySpark, SQL

## 📋 Prerequisites

- AWS Account with appropriate permissions
- Python 3.9+
- Terraform 1.0+ (for infrastructure deployment)
- AWS CLI configured
- Basic understanding of Kafka and Spark

## 🛠️ Quick Start

### 1. Clone and Setup

```bash
git clone <your-repo-url>
cd realtime-ecommerce-analytics
pip install -r requirements.txt
```

### 2. Deploy AWS Infrastructure

```bash
cd infrastructure/terraform
terraform init
terraform plan
terraform apply
```

This creates:
- VPC and networking
- MSK (Kafka) cluster
- EMR cluster with Spark
- S3 buckets
- DynamoDB tables
- IAM roles

### 3. Start Event Producers

```bash
# Generate page view events
python kafka/producers/event_producer.py --event-type page_view --rate 100

# Generate sales events
python kafka/producers/sales_producer.py --rate 50
```

### 4. Submit Spark Streaming Jobs

```bash
# Submit to EMR cluster
aws emr add-steps --cluster-id <cluster-id> \
  --steps Type=Spark,Name="RealTimeSales",ActionOnFailure=CONTINUE,\
  Args=[spark/streaming/realtime_sales.py]
```

### 5. Launch Dashboard

```bash
streamlit run dashboards/streamlit_dashboard.py
```

Access at `http://localhost:8501`

## 📊 Analytics Capabilities

### Real-Time Sales Metrics
- Revenue per minute/hour/day
- Top selling products (updated every 5 seconds)
- Sales by category and region
- Average order value trends
- Conversion rates

### Customer Behavior Analytics
- Active user count
- Cart abandonment rate
- Browse-to-purchase conversion
- Session duration analysis
- User journey tracking
- Anomaly detection

### Product Insights
- Trending products
- Frequently bought together
- Real-time product recommendations
- Inventory velocity
- Category performance

## 🎯 Event Types

The pipeline processes various e-commerce events:

- **page_view**: User views a product page
- **search**: User searches for products
- **add_to_cart**: Product added to cart
- **remove_from_cart**: Product removed
- **checkout_initiated**: Checkout process started
- **purchase_completed**: Successful purchase
- **product_review**: User submits review

## 📈 Performance

- **Throughput**: 10,000+ events/second
- **Latency**: < 5 seconds (event to dashboard)
- **Kafka Retention**: 7 days
- **EMR Cluster**: 3-5 nodes (auto-scaling)
- **Dashboard Refresh**: Every 5 seconds

## 🔍 Monitoring

- **CloudWatch Dashboards**: EMR cluster health, Kafka metrics
- **Custom Metrics**: Business KPIs, conversion rates
- **Alerts**: High lag, job failures, anomalies
- **Logs**: Centralized in CloudWatch Logs

## 🧪 Testing

```bash
# Run unit tests
pytest tests/

# Test Kafka producer
python kafka/producers/event_producer.py --test-mode

# Integration test
python tests/test_end_to_end.py
```

## 📖 Documentation

- [Architecture Guide](docs/ARCHITECTURE.md): Detailed design and data flow
- [Setup Guide](docs/SETUP.md): Step-by-step deployment
- [AWS Deployment](docs/AWS_DEPLOYMENT.md): AWS-specific instructions

## 💰 Cost Optimization

- Auto-termination of idle EMR clusters
- MSK cluster right-sizing
- S3 lifecycle policies
- DynamoDB on-demand pricing
- Spot instances for EMR task nodes

## 🔐 Security

- VPC isolation for all services
- IAM roles with least privilege
- Encryption at rest (S3, Kafka)
- Encryption in transit (TLS)
- Security groups and NACLs

## 👤 Author

**Umair Ali**  
Senior Data Engineer  
[umair.ali.ashraf628@gmail.com](mailto:umair.ali.ashraf628@gmail.com)

---

**Note**: This project demonstrates real-time streaming analytics capabilities. Sample data generators are included. For production use, integrate with actual e-commerce systems and add authentication, error handling, and disaster recovery mechanisms.
