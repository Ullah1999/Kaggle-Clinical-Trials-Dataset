# Databricks notebook source
# DBTITLE 1,Pipeline Overview
# MAGIC %md
# MAGIC # Clinical Trials Data Pipeline - End-to-End Orchestration
# MAGIC
# MAGIC This notebook orchestrates the complete clinical trials data pipeline from bronze to gold layers.
# MAGIC
# MAGIC ## Configuration:
# MAGIC
# MAGIC Set the `env` variable to target different environments:
# MAGIC * `clinical_trials_dev` - Development environment (clinical_trials_dev)
# MAGIC * `clinical_trials_staging` - Staging environment (clinical_trials_staging)  
# MAGIC * `clinical_trials_prod` - Production environment (clinical_trials_prod)
# MAGIC
# MAGIC ## Pipeline Stages:
# MAGIC
# MAGIC 1. **Setup** - Create catalog, schemas, volumes, and tables
# MAGIC 2. **Bronze** - Ingest raw data from Kaggle
# MAGIC 3. **Silver** - Clean and normalize data into dimension tables
# MAGIC 4. **Gold** - Create analytical views for reporting
# MAGIC
# MAGIC ## Tables Created:
# MAGIC
# MAGIC **Bronze Layer:**
# MAGIC * `raw_clinical_trials` - Raw data with metadata columns
# MAGIC
# MAGIC **Silver Layer:**
# MAGIC * `clean_clinical_trials` - Cleaned and validated data
# MAGIC * `organizations` - Organization dimension
# MAGIC * `trials` - Trial dimension with row hashing
# MAGIC * `conditions` - Trial conditions (exploded)
# MAGIC * `interventions` - Trial interventions (exploded)
# MAGIC
# MAGIC **Gold Layer Views:**
# MAGIC * `total_trials_per_organization` - Trials by organization
# MAGIC * `total_trials_per_intervention` - Completed trials by intervention
# MAGIC * `total_trials_per_condition` - Trials by medical condition
# MAGIC * `total_trials_by_phase_and_study_type` - Distribution by phase and study type

# COMMAND ----------

# DBTITLE 1,Configuration
# Pipeline Configuration
env = "clinical_trials_dev" 

print(f"Environment: {env}")
print(f"Target Catalog: {env}")



# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IF EXISTS clinical_trials_dev CASCADE

# COMMAND ----------

# MAGIC %run ./01-config-setup

# COMMAND ----------

# DBTITLE 1,Stage 1: Setup - Create Database Schema
print("="*80)
print("STAGE 1: SETUP - Creating catalog, schemas, and tables")
print("="*80)


# Instantiate Setup class and run setup
setup = Setup(env)
setup.setup()

print("\n✓ Setup completed successfully")
print("\nCreated:")
print(f"  - {env}")
print("  - Schemas: bronze, silver, gold")
print("  - Volume: bronze.raw_data")
print("  - Silver dimension tables: organizations, trials, conditions, interventions")
print("  - Gold views: total_trials_per_intervention, total_trials_per_organization")

# COMMAND ----------

# MAGIC %run ./02-bronze

# COMMAND ----------

# MAGIC %pip install kaggle

# COMMAND ----------

# DBTITLE 1,Stage 2: Bronze - Ingest Raw Data
print("="*80)
print("STAGE 2: BRONZE - Ingesting raw data from Kaggle")
print("="*80)

# Instantiate Bronze class and run ingestion
bronze = Bronze(env)
bronze.ingest_from_kaggle()
bronze.write_to_bronze()
bronze.validate()

print("\n✓ Bronze layer completed successfully")
print("\nProcessed:")
print("  - Downloaded clinical trials data from Kaggle")
print("  - Wrote raw data to bronze.raw_clinical_trials")
print("  - Added metadata columns (_source_file, _ingested_at, _batch_id)")
print("  - Validated record counts: 300,000 records")

# COMMAND ----------

# MAGIC %run ./03-silver

# COMMAND ----------

# DBTITLE 1,Stage 3: Silver - Clean and Normalize Data
print("="*80)
print("STAGE 3: SILVER - Cleaning and normalizing data")
print("="*80)


# Instantiate Silver class and run cleaning and normalization
silver = Silver(env)
silver.clean_table()
silver.normalize()

print("\n✓ Silver layer completed successfully")
print("\nProcessed:")
print("  - Cleaned raw clinical trials data")
print("  - Populated organizations dimension")
print("  - Populated trials dimension with row hashing")
print("  - Exploded and populated conditions")
print("  - Exploded and populated interventions")

# COMMAND ----------

# MAGIC %run ./04-gold

# COMMAND ----------

# DBTITLE 1,Stage 4: Gold - Create Analytics Views
print("="*80)
print("STAGE 4: GOLD - Creating analytical views")
print("="*80)

# Instantiate Gold class and create all views
gold = Gold(env)
gold.total_trials_per_organization_view()
gold.total_trials_per_intervention_view()
gold.total_trials_per_condition_view()
gold.total_trials_by_phase_and_study_type_view()

print("\n✓ Gold layer completed successfully")
print("\nCreated views:")
print("  - total_trials_per_organization")
print("  - total_trials_per_intervention (completed trials only)")
print("  - total_trials_per_condition")
print("  - total_trials_by_phase_and_study_type")

# COMMAND ----------

# DBTITLE 1,Pipeline Complete - Summary
print("=" * 80)
print("PIPELINE EXECUTION COMPLETE")
print("=" * 80)

# Validate tables exist
print("\n✓ Validating created objects...\n")

tables = spark.sql(f"""
    SELECT table_schema, table_name, table_type
    FROM {env}.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold')
    ORDER BY table_schema, table_name
""").toPandas()

print(f"Total objects created: {len(tables)}\n")

for schema in ['bronze', 'silver', 'gold']:
    schema_tables = tables[tables['table_schema'] == schema]
    if not schema_tables.empty:
        print(f"{schema.upper()} Layer ({len(schema_tables)} objects):")
        for _, row in schema_tables.iterrows():
            print(f"  - {row['table_name']} ({row['table_type']})")
        print()

# Show record counts
print("\nRecord Counts:")
print(f"  Bronze raw_clinical_trials: {spark.table(f'{env}.bronze.raw_clinical_trials').count():,}")
print(f"  Silver clean_clinical_trials: {spark.table(f'{env}.silver.clean_clinical_trials').count():,}")
print(f"  Silver organizations: {spark.table(f'{env}.silver.organizations').count():,}")
print(f"  Silver trials: {spark.table(f'{env}.silver.trials').count():,}")
print(f"  Silver conditions: {spark.table(f'{env}.silver.conditions').count():,}")
print(f"  Silver interventions: {spark.table(f'{env}.silver.interventions').count():,}")

print("\n" + "=" * 80)
print("✓ Pipeline executed successfully!")
print("=" * 80)