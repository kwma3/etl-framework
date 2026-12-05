#!/usr/bin/env bash
set -euo pipefail

echo "Initializing S3 buckets and DynamoDB metadata table for Airflow POC..."

awslocal s3 mb s3://etl-framework-raw-dev || true
awslocal s3 mb s3://etl-framework-processed-dev || true

awslocal dynamodb create-table \
  --table-name etl-framework-metadata-dev \
  --attribute-definitions \
    AttributeName=job_id,AttributeType=S \
    AttributeName=timestamp,AttributeType=S \
  --key-schema \
    AttributeName=job_id,KeyType=HASH \
    AttributeName=timestamp,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST || true

echo "Airflow POC AWS resources initialized."
