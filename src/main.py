from pyspark.sql import SparkSession
from validator import DynamicPolicyValidator
import argparse
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session(app_name="PolicyValidatorOminimo") -> SparkSession:
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

def main():
    parser = argparse.ArgumentParser(description="Dynamic Policy Validator")
    parser.add_argument("--input", required=True, help="Input data path")
    parser.add_argument("--output", required=True, help="Output base path")
    parser.add_argument("--metadata", required=True, help="Metadata config path")
    parser.add_argument("--env", default="dev", help="Environment (dev/prod)")
    
    args = parser.parse_args()
    
    logger.info(f"Starting Dynamic Policy Validator in {args.env} environment")
    
    spark = create_spark_session()
    
    try:
        # Initialize validator
        validator = DynamicPolicyValidator(spark, args.metadata)
        
        # Process data
        results = validator.process(args.input, args.output)
        
        logger.info(f"Processing complete: Valid={results['valid_count']}, "
                   f"Invalid={results['invalid_count']}")
        
    except Exception as e:
        logger.error(f"Processing failed: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()