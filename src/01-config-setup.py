# Databricks notebook source
import re
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# COMMAND ----------

# DBTITLE 1,Cell 1
class Setup():    
    def __init__(self, env):      
        self.catalog = env
        self.bronze_db = "bronze"
        self.silver_db = "silver"
        self.gold_db = "gold"
        self.raw_data_path =  f"{self.catalog}.{self.bronze_db}.raw_data"
        self.dataset_slug = "danielansted/clinicaltrials-gov-clinical-trials-dataset"
    

    def create_catalog(self):
        print(f"Creating the catalog {self.catalog}")
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {self.catalog}")
        

    def create_database(self, db):
        #spark.catalog.clearCache()
        spark.sql(f"USE CATALOG {self.catalog}")
        print(f"Creating the database {self.catalog}.{db}...", end='')
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        print("Done")

    def create_volume(self):
        print(f"Creating the volume {self.raw_data_path}...", end='')
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {self.raw_data_path}")
        print("Done")

    def raw_clinical_trials(self):
        print(f"Creating raw_clinical_trials table...", end='')
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {self.catalog}.{self.bronze_db}.raw_clinical_trials (
                    `_c0` STRING,
                    `Organization Full Name` STRING,
                    `Organization Class` STRING,
                    `Responsible Party` STRING,
                    `Brief Title` STRING,
                    `Full Title` STRING,
                    `Overall Status` STRING,
                    `Start Date` STRING,
                    `Standard Age` STRING,
                    `Conditions` STRING,
                    `Primary Purpose` STRING,
                    `Interventions` STRING,
                    `Intervention Description` STRING,
                    `Study Type` STRING,
                    `Phases` STRING,
                    `Outcome Measure` STRING,
                    `Medical Subject Headings` STRING,
                    `_source_file` STRING,
                    `_ingested_at` TIMESTAMP,
                    `_batch_id` STRING
                    )
                    TBLPROPERTIES (
                    'delta.columnMapping.mode' = 'name')
                """) 
        print("Done")

    def clean_clinical_trials(self):
        print("Creating clean_clinical_trials table...", end="")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self.catalog}.{self.silver_db}.clean_clinical_trials (
                organization_full_name STRING,
                organization_class STRING,
                responsible_party STRING,
                brief_title STRING,
                full_title STRING,
                overall_status STRING,
                start_date DATE,
                standard_age STRING,
                conditions STRING,
                primary_purpose STRING,
                interventions STRING,
                intervention_description STRING,
                study_type STRING,
                phases STRING,
                outcome_measure STRING,
                medical_subject_headings STRING,
                source_file STRING,
                ingested_at TIMESTAMP,
                batch_id STRING,
                trial_id STRING NOT NULL,
                CONSTRAINT clean_clinical_trials_pk PRIMARY KEY (trial_id) RELY
            )
        """)
        print("Done")

    def add_constraints(self):
        table_name = f"{self.catalog}.{self.silver_db}.clean_clinical_trials"

        constraints = {
            "valid_organization_class": """
                organization_class IN (
                    'OTHER', 'INDUSTRY', 'NIH', 'OTHER_GOV',
                    'NETWORK', 'FED', 'INDIV'
                )
                OR organization_class IS NULL
            """,
            "valid_responsible_party": """
                responsible_party IN (
                    'SPONSOR', 'PRINCIPAL_INVESTIGATOR', 'SPONSOR_INVESTIGATOR'
                )
                OR responsible_party IS NULL
            """,
            "valid_overall_status": """
                overall_status IN (
                    'COMPLETED', 'TERMINATED', 'NOT_YET_RECRUITING',
                    'RECRUITING', 'ACTIVE_NOT_RECRUITING', 'WITHDRAWN',
                    'SUSPENDED', 'ENROLLING_BY_INVITATION',
                    'APPROVED_FOR_MARKETING', 'WITHHELD',
                    'NO_LONGER_AVAILABLE', 'AVAILABLE',
                    'TEMPORARILY_NOT_AVAILABLE'
                )
                OR overall_status IS NULL
            """,
            "valid_primary_purpose": """
                primary_purpose IN (
                    'TREATMENT', 'SUPPORTIVE_CARE', 'BASIC_SCIENCE',
                    'HEALTH_SERVICES_RESEARCH', 'PREVENTION',
                    'DIAGNOSTIC', 'OTHER', 'DEVICE_FEASIBILITY',
                    'SCREENING', 'ECT'
                )
                OR primary_purpose IS NULL
            """,
            "valid_study_type": """
                study_type IN (
                    'INTERVENTIONAL', 'OBSERVATIONAL', 'EXPANDED_ACCESS'
                )
                OR study_type IS NULL
            """
        }

        for constraint_name, condition in constraints.items():
            spark.sql(f"""
                ALTER TABLE {table_name}
                ADD CONSTRAINT {constraint_name}
                CHECK ({condition})
            """)
            print(f"Added constraint: {constraint_name}")

    def organizations_table(self):
        print("Creating organizations table...", end="")
        spark.sql(f"""
            CREATE OR REPLACE TABLE {self.catalog}.{self.silver_db}.organizations (
                organization_full_name STRING NOT NULL,
                organization_class STRING,
                CONSTRAINT organizations_pk PRIMARY KEY (organization_full_name)
            )
            CLUSTER BY (organization_class)
        """)
        print("Done")

    def trials_table(self):
        print("Creating trials table...", end="")
        spark.sql(f"""
            CREATE OR REPLACE TABLE {self.catalog}.{self.silver_db}.trials (
                trial_id STRING NOT NULL,
                organization_full_name STRING,
                brief_title STRING,
                full_title STRING,
                responsible_party STRING,
                overall_status STRING,
                start_date DATE,
                standard_age STRING,
                primary_purpose STRING,
                study_type STRING,
                phases STRING,
                CONSTRAINT trials_pk PRIMARY KEY (trial_id)
            )
        """)
        print("Done")

    def conditions_table(self):
        print("Creating conditions table...", end="")
        spark.sql(f"""
            CREATE OR REPLACE TABLE {self.catalog}.{self.silver_db}.conditions (
                trial_id STRING NOT NULL,
                condition STRING,
                CONSTRAINT conditions_pk PRIMARY KEY (trial_id, condition) RELY
            )
            CLUSTER BY (trial_id)
        """)
        print("Done")

    def interventions_table(self):
        print("Creating interventions table...", end="")
        spark.sql(f"""
            CREATE OR REPLACE TABLE {self.catalog}.{self.silver_db}.interventions (
                trial_id STRING NOT NULL,
                intervention STRING,
                intervention_description STRING,
                CONSTRAINT interventions_pk PRIMARY KEY (trial_id, intervention) RELY
            )
            CLUSTER BY (trial_id)
        """)
        print("Done")
        
    def setup(self):
        self.create_catalog()
        self.create_database(self.bronze_db)
        self.create_database(self.silver_db)
        self.create_database(self.gold_db)
        self.create_volume()

        #Bronze
        self.raw_clinical_trials()

        #Silver
        self.clean_clinical_trials()
        self.add_constraints()
        
        self.organizations_table()
        self.trials_table()
        self.conditions_table()
        self.interventions_table()

        #gold tables
        

        

    def drop_db(self, db):
        if spark.sql(f"SHOW DATABASES IN {self.catalog}").filter(f"databaseName == '{db}'").count() == 1:
            print(f"Dropping the database {self.catalog}.{db}...", end='')
            spark.sql(f"DROP DATABASE {self.catalog}.{db} CASCADE")
            print("Done")

    def cleanup(self): 
            self.drop_db(self.bronze_db)
            self.drop_db(self.silver_db)
            self.drop_db(self.gold_db)