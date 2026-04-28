from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp, map_concat, when, struct, to_json, collect_list, create_map, map_keys
from pyspark.sql.functions import size as spark_size
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, size
import json
import logging
from datetime import datetime
from typing import Dict, List, Any
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DynamicPolicyValidator:
    """Dynamically validates data based on metadata configuration"""
    
    def __init__(self, spark: SparkSession, metadata_path: str):
        self.spark = spark
        self.metadata = self._load_metadata(metadata_path)
        self.validation_rules = self._build_validation_rules()
        
    def _load_metadata(self, path: str) -> Dict:
        """Load metadata configuration"""
        with open(path, 'r') as f:
            return json.load(f)
    
    def _build_validation_rules(self) -> List[Dict]:
        """Build dynamic validation rules from metadata"""
        rules = []
        for field in self.metadata['fields']:
            field_rules = {
                'field': field['name'],
                'type': field['type'],
                'required': field.get('required', False),
                'validations': field.get('validations', [])
            }
            rules.append(field_rules)
        return rules
    
    def _apply_field_validation(self, df: DataFrame) -> DataFrame:
        """Dynamically apply all validations to each field"""

        # Start with empty error map
        df = df.withColumn("validation_errors", create_map())

        for rule in self.validation_rules:
            field_name = rule["field"]

            # Skip if field doesn't exist
            if field_name not in df.columns:
                if rule["required"]:
                    logger.warning(f"Required field '{field_name}' missing from data")
                continue

            for validation in rule["validations"]:
                validation_type = validation["type"]
                error_message = validation["message"]

                if validation_type == "not_empty":
                    condition = (
                        col(field_name).isNull() |
                        (col(field_name) == "") |
                        (col(field_name) == "null")
                    )
                    error_key = f"{field_name}_empty"

                elif validation_type == "not_null":
                    condition = col(field_name).isNull()
                    error_key = f"{field_name}_null"

                elif validation_type == "regex":
                    pattern = validation["pattern"]
                    condition = ~col(field_name).rlike(pattern)
                    error_key = f"{field_name}_format"

                elif validation_type == "range":
                    min_val = validation.get("min")
                    max_val = validation.get("max")

                    if min_val is not None and max_val is not None:
                        condition = ~(
                            (col(field_name) >= min_val) &
                            (col(field_name) <= max_val)
                        )
                    elif min_val is not None:
                        condition = col(field_name) < min_val
                    else:
                        condition = col(field_name) > max_val

                    error_key = f"{field_name}_range"

                else:
                    continue

                # Add validation error into map
                df = df.withColumn(
                    "validation_errors",
                    when(
                        condition,
                        map_concat(
                            col("validation_errors"),
                            create_map(
                                lit(error_key),
                                lit(error_message)
                            )
                        )
                    ).otherwise(col("validation_errors"))
                )

        # Record is valid if no errors
        df = df.withColumn(
            "is_valid",
            when(
                col("validation_errors").isNull(), True
            ).when(
                map_keys(col("validation_errors")).isNull(), True
            ).when(
                spark_size(map_keys(col("validation_errors"))) == 0, True
            ).otherwise(False)
)

        return df
    
    def process(self, input_path: str, output_base_path: str) -> Dict:
        """Main processing method"""
        
        logger.info(f"Processing data from {input_path}")
        
        # Read input data (dynamic schema detection)
        df = self.spark.read.json(input_path)
        
        # Add ingestion metadata
        df = df.withColumn("ingestion_timestamp", current_timestamp())
        
        # Apply dynamic validations
        df_validated = self._apply_field_validation(df)
        
        # Split into valid and invalid records
        df_valid = df_validated.filter(col("is_valid") == True).drop("validation_errors", "is_valid")
        df_invalid = df_validated.filter(col("is_valid") == False).drop("is_valid")
        
        # Prepare output paths with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        valid_path = f"{output_base_path}/valid/ingestion_dt={timestamp}"
        invalid_path = f"{output_base_path}/invalid/ingestion_dt={timestamp}"
        
        # Write valid records
        if df_valid.count() > 0:
            df_valid.write.mode("overwrite").json(valid_path)
            logger.info(f"Wrote {df_valid.count()} valid records to {valid_path}")
        
        # Write invalid records with errors
        if df_invalid.count() > 0:
            # Format validation errors as JSON string for better readability
            df_invalid = df_invalid.withColumn(
                "validation_errors_json", 
                to_json(col("validation_errors"))
            ).drop("validation_errors")
            
            df_invalid.write.mode("overwrite").json(invalid_path)
            logger.info(f"Wrote {df_invalid.count()} invalid records to {invalid_path}")
        
        return {
            "valid_count": df_valid.count(),
            "invalid_count": df_invalid.count(),
            "timestamp": timestamp
        }