#!/usr/bin/env python3
"""
E-Commerce Data Lake ETL Pipeline
Main orchestration script for batch and real-time data processing
"""

import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, schema_of_json
import boto3

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class EcommerceETL:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("ecommerce-data-lake") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .getOrCreate()
        
        self.s3_client = boto3.client('s3')
        self.data_lake_bucket = "ecommerce-data-lake-prod"
        
    def ingest_orders(self, source_path: str) -> None:
        """Ingest order data from source into data lake"""
        try:
            logger.info(f"Ingesting orders from {source_path}")
            
            # Read source data
            df = self.spark.read.format("csv") \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .load(source_path)
            
            # Transform
            df_transformed = df \
                .withColumn("ingestion_date", col("ingestion_date").cast("date")) \
                .withColumn("order_amount", col("order_amount").cast("decimal(10,2)"))
            
            # Write to Delta Lake (S3)
            df_transformed.write \
                .mode("append") \
                .format("delta") \
                .partitionBy("ingestion_date") \
                .save(f"s3a://{self.data_lake_bucket}/raw/orders")
            
            logger.info("Order ingestion completed successfully")
            
        except Exception as e:
            logger.error(f"Error ingesting orders: {str(e)}")
            raise
    
    def aggregate_daily_metrics(self) -> None:
        """Aggregate daily sales metrics"""
        try:
            logger.info("Aggregating daily metrics")
            
            # Read orders
            orders = self.spark.read.format("delta") \
                .load(f"s3a://{self.data_lake_bucket}/raw/orders")
            
            # Calculate aggregates
            daily_metrics = orders.groupBy("ingestion_date", "product_category") \
                .agg({
                    "order_amount": "sum",
                    "order_id": "count"
                }) \
                .withColumnRenamed("sum(order_amount)", "total_revenue") \
                .withColumnRenamed("count(order_id)", "order_count")
            
            # Write to processed layer
            daily_metrics.write \
                .mode("overwrite") \
                .format("delta") \
                .partitionBy("ingestion_date") \
                .save(f"s3a://{self.data_lake_bucket}/processed/daily_metrics")
            
            logger.info("Daily metrics aggregation completed")
            
        except Exception as e:
            logger.error(f"Error aggregating metrics: {str(e)}")
            raise
    
    def run_data_quality_checks(self) -> bool:
        """Run data quality validations"""
        logger.info("Running data quality checks")
        
        try:
            orders = self.spark.read.format("delta") \
                .load(f"s3a://{self.data_lake_bucket}/raw/orders")
            
            # Check for nulls in critical fields
            null_checks = orders.select([
                col(c).cast("string").isNull().cast("int").alias(c + "_null_count")
                for c in ["order_id", "order_amount"]
            ]).collect()[0]
            
            if null_checks[0] > 0 or null_checks[1] > 0:
                logger.warning("Null values detected in critical fields")
                return False
            
            logger.info("Data quality checks passed")
            return True
            
        except Exception as e:
            logger.error(f"Error running quality checks: {str(e)}")
            return False


def main():
    """Main ETL orchestration"""
    etl = EcommerceETL()
    
    # Run pipeline steps
    etl.ingest_orders("s3a://ecommerce-data-lake-prod/incoming/orders.csv")
    
    if etl.run_data_quality_checks():
        etl.aggregate_daily_metrics()
        logger.info("ETL pipeline completed successfully")
    else:
        logger.error("ETL pipeline failed quality checks")


if __name__ == "__main__":
    main()
