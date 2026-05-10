# Databricks notebook source
# MAGIC %run ./01-config-setup
# MAGIC

# COMMAND ----------

# DBTITLE 1,Cell 2
class Bronze():
    def __init__(self, env):        
        self.setup = Setup(env)
        self.catalog = self.setup.catalog
        self.bronze_db = self.setup.bronze_db
        self.raw_data_path = f"/Volumes/{self.catalog}/{self.bronze_db}/raw_data"
        self.dataset_slug = self.setup.dataset_slug
        spark.sql(f"USE {self.catalog}.{self.bronze_db}")
        

    def ingest_from_kaggle(self):
        import os
        import subprocess
        subprocess.run(
            [
                "kaggle",
                "datasets",
                "download",
                "-d",
                self.dataset_slug,
                "-p",
                self.raw_data_path,
                "--unzip"
            ],
            check=True
        )

    def write_to_bronze(self):
        from pyspark.sql import functions as F
        from uuid import uuid4

        #List all CSV files
        csv_files = [
            f.path
            for f in dbutils.fs.ls(self.raw_data_path)
            if f.name.endswith(".csv")
        ]

        #read all files
        raw_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .csv(csv_files)
        );

        #Add metadata columns and row_hash        
        batch_id = str(uuid4())

        bronze_df = (
            raw_df
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_batch_id", F.lit(batch_id))
        );

        #Write to bronze table
        (
            bronze_df.limit(300000).write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "false")
            .option("delta.columnMapping.mode", "name")
            .saveAsTable(f"{self.catalog}.{self.bronze_db}.raw_clinical_trials")
        )

    def assert_count(self, table_name, expected_count):
        print(f"Validating record counts in {table_name}...", end='')
        actual_count = spark.read.table(f"{self.catalog}.{self.bronze_db}.{table_name}").count()
        assert actual_count == expected_count, f"Expected {expected_count:,} records, found {actual_count:,} in {table_name}" 
        print(f"Found {actual_count:,} / Expected {expected_count:,} records : Success")        
        
    def validate(self):
        import time
        start = int(time.time())
        print(f"\nValidating bronze layer records...")
        self.assert_count("raw_clinical_trials", 300000)
        print(f"Bronze layer validation completed in {int(time.time()) - start} seconds")                


