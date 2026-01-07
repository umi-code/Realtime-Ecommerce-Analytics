# EMR Cluster Configuration

resource "aws_emr_cluster" "analytics_cluster" {
  name          = "${var.project_name}-emr-cluster"
  release_label = "emr-6.15.0"
  applications  = ["Spark", "Hadoop", "Hive", "Zeppelin"]
  
  service_role = aws_iam_role.emr_service_role.arn
  
  ec2_attributes {
    subnet_id                         = aws_subnet.public[0].id
    emr_managed_master_security_group = aws_security_group.emr_master.id
    emr_managed_slave_security_group  = aws_security_group.emr_slave.id
    instance_profile                  = aws_iam_instance_profile.emr_profile.arn
    key_name                          = var.key_name
  }
  
  master_instance_group {
    instance_type  = "m5.xlarge"
    instance_count = 1
    
    ebs_config {
      size                 = 100
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }
  
  core_instance_group {
    instance_type  = "m5.xlarge"
    instance_count = 2
    
    ebs_config {
      size                 = 100
      type                 = "gp3"
      volumes_per_instance = 1
    }
    
    autoscaling_policy = <<EOF
{
  "Constraints": {
    "MinCapacity": 2,
    "MaxCapacity": 5
  },
  "Rules": [
    {
      "Name": "ScaleOutMemoryPercentage",
      "Action": {
        "SimpleScalingPolicyConfiguration": {
          "AdjustmentType": "CHANGE_IN_CAPACITY",
          "ScalingAdjustment": 1,
          "CoolDown": 300
        }
      },
      "Trigger": {
        "CloudWatchAlarmDefinition": {
          "ComparisonOperator": "GREATER_THAN",
          "EvaluationPeriods": 1,
          "MetricName": "YARNMemoryAvailablePercentage",
          "Namespace": "AWS/ElasticMapReduce",
          "Period": 300,
          "Statistic": "AVERAGE",
          "Threshold": 75.0,
          "Unit": "PERCENT"
        }
      }
    }
  ]
}
EOF
  }
  
  configurations_json = <<EOF
[
  {
    "Classification": "spark",
    "Properties": {
      "maximizeResourceAllocation": "true"
    }
  },
  {
    "Classification": "spark-defaults",
    "Properties": {
      "spark.dynamicAllocation.enabled": "true",
      "spark.shuffle.service.enabled": "true",
      "spark.sql.adaptive.enabled": "true",
      "spark.serializer": "org.apache.spark.serializer.KryoSerializer"
    }
  }
]
EOF
  
  log_uri = "s3://${aws_s3_bucket.emr_logs.bucket}/logs/"
  
  tags = {
    Name        = "${var.project_name}-emr-cluster"
    Environment = "Production"
  }
  
  bootstrap_action {
    name = "Install Python dependencies"
    path = "s3://${aws_s3_bucket.data_lake.bucket}/bootstrap/install_dependencies.sh"
  }
}

# IAM Instance Profile for EMR
resource "aws_iam_instance_profile" "emr_profile" {
  name = "${var.project_name}-emr-profile"
  role = aws_iam_role.emr_ec2_role.name
}

resource "aws_iam_role" "emr_ec2_role" {
  name = "${var.project_name}-emr-ec2-role"
  
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_ec2_policy" {
  role       = aws_iam_role.emr_ec2_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforEC2Role"
}

# Security Group for EMR Slave Nodes
resource "aws_security_group" "emr_slave" {
  name        = "${var.project_name}-emr-slave-sg"
  description = "Security group for EMR slave nodes"
  vpc_id      = aws_vpc.main.id
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "${var.project_name}-emr-slave-sg"
  }
}

variable "key_name" {
  description = "EC2 Key Pair name"
  default     = "your-key-pair"
}

output "emr_cluster_id" {
  value = aws_emr_cluster.analytics_cluster.id
}

output "emr_master_public_dns" {
  value = aws_emr_cluster.analytics_cluster.master_public_dns
}
