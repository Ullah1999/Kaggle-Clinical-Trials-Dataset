# Databricks notebook source
# MAGIC %run ./01-config-setup
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Cell 2
class Silver():
    def __init__(self, env):        
        self.setup = Setup(env)
        self.catalog = self.setup.catalog
        self.bronze_db = self.setup.bronze_db
        self.silver_db = self.setup.silver_db
        spark.sql(f"USE {self.catalog}.{self.silver_db}")
        self.missing_values = [
            "",
            "unknown",
            "UNKNOWN",
            "Unknown",
            "null",
            "NULL",
            "NaN",
            "nan",
            "NA",
            "N/A",
            "No phases listed"
        ]
        self.categorical_cols = [
            "organization_class",
            "responsible_party",
            "overall_status",
            "standard_age",
            "primary_purpose",
            "study_type",
            "phases"
        ]
        self.dedupe_cols = [
            "organization_full_name",
            "full_title",
            "start_date"
        ]

    def clean_col_name(self, name):
        cleaned = name.strip().lower()
        cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", cleaned)
        cleaned = re.sub(r"_+", "_", cleaned)
        cleaned = cleaned.strip("_")
        return cleaned or "unnamed_col"
    
    def clean_col_names(self, silver_df):
        old_cols = silver_df.columns
        new_cols = [self.clean_col_name(col) for col in silver_df.columns]
        silver_df = silver_df.select(
            *[
                F.col(f"`{old}`").alias(new)
                for old, new in zip(old_cols, new_cols)
            ]
        )       

        if "c0" in silver_df.columns:
            silver_df = silver_df.drop("c0")

        for c in silver_df.columns:
            if c != "ingested_at":
                silver_df = silver_df.withColumn(
                    c,
                    F.regexp_replace(F.trim(F.col(f"`{c}`")), r"\s+", " ")
                )
        return silver_df
    
    def clean_missing_values(self, silver_df):
        
        for c in silver_df.columns:
            if c != "phases":
                silver_df = silver_df.withColumn(
                    c,
                    F.when(F.upper(F.col(f"`{c}`")).isin(self.missing_values), None)
                    .otherwise(F.col(f"`{c}`"))
                )

        silver_df = silver_df.withColumn(
            "phases",
            F.when(F.upper(F.col("phases")) == "NA", "NOT_APPLICABLE")
            .when(F.upper(F.col("phases")).isin(["UNKNOWN", "NO PHASES LISTED", ""]), None)
            .otherwise(F.upper(F.col("phases")))
        )
        return silver_df
    
    def clean_date(self, silver_df):
        silver_df = silver_df.withColumn(
            "start_date",
            F.expr("coalesce(try_to_date(trim(start_date), 'yyyy-MM-dd'), try_to_date(concat(trim(start_date), '-01'), 'yyyy-MM-dd'))")
        )
        return silver_df
    
    def dedup(self, silver_df):
        silver_df = silver_df.dropDuplicates(self.dedupe_cols);
        return silver_df

    def add_trial_id(self, silver_df):
        silver_df = silver_df.withColumn(
            "trial_id",
            F.sha2(
                F.concat_ws(
                    "||",
                    *[
                        F.coalesce(F.col(c).cast("string"), F.lit(""))
                        for c in self.dedupe_cols
                    ]
                ),
                256
            )
        )
        return silver_df

    def write_table(self, silver_df, table):
        silver_df.write.mode("overwrite").saveAsTable(table)
        print(f"Table {table} written")

    def clean_table(self):
        #read the bronze table
        silver_df = spark.table(f"{self.catalog}.{self.bronze_db}.raw_clinical_trials")

        #clean column names
        silver_df = self.clean_col_names(silver_df)

        #clean missing values
        silver_df = self.clean_missing_values(silver_df)

        #clean date format
        silver_df = self.clean_date(silver_df)

        #drop duplicates
        silver_df = self.dedup(silver_df)

        #add row hash
        silver_df = self.add_trial_id(silver_df)

        #write to table
        self.write_table(silver_df, f"{self.catalog}.{self.silver_db}.clean_clinical_trials")

    def populate_organizations(self):
        print("Populating organizations table...", end="")
        # Read from clean_clinical_trials and get distinct organizations
        org_df = (
            spark.table(f"{self.catalog}.{self.silver_db}.clean_clinical_trials")
            .select("organization_full_name", "organization_class")
            .distinct()
        )
        
        # Write to organizations table
        org_df.write.mode("overwrite").saveAsTable(f"{self.catalog}.{self.silver_db}.organizations")
        
        # Optimize the table
        spark.sql(f"OPTIMIZE {self.catalog}.{self.silver_db}.organizations")
        print("Done")

    def populate_trials(self):
        print("Populating trials table...", end="")

        trials_df = spark.table(f"{self.catalog}.{self.silver_db}.clean_clinical_trials")

        trials_df = trials_df.select(
            "trial_id",
            "organization_full_name",
            "brief_title",
            "full_title",
            "responsible_party",
            "overall_status",
            "start_date",
            "standard_age",
            "primary_purpose",
            "study_type",
            "phases"
        )

        trials_df.write.mode("overwrite").saveAsTable(
            f"{self.catalog}.{self.silver_db}.trials"
        )

        spark.sql(f"OPTIMIZE {self.catalog}.{self.silver_db}.trials")
        print("Done")

    def populate_conditions(self):
        print("Populating conditions table...", end="")

        conditions_df = spark.table(
            f"{self.catalog}.{self.silver_db}.clean_clinical_trials"
        )

        conditions_df = conditions_df.filter(F.col("conditions").isNotNull())

        conditions_df = conditions_df.withColumn(
            "condition_raw",
            F.explode(F.split(F.col("conditions"), ","))
        )

        conditions_df = conditions_df.withColumn(
            "condition",
            F.trim(F.col("condition_raw"))
        ).drop("condition_raw")

        conditions_df = (
            conditions_df
            .filter(F.col("condition").isNotNull())
            .filter(F.col("condition") != "")
            .select(
                "trial_id",
                "condition"
            )
            .distinct()
        )

        conditions_df.write.mode("overwrite").saveAsTable(
            f"{self.catalog}.{self.silver_db}.conditions"
        )

        spark.sql(f"OPTIMIZE {self.catalog}.{self.silver_db}.conditions")
        print("Done")

    def populate_interventions(self):
        print("Populating interventions table...", end="")

        interventions_df = spark.table(
            f"{self.catalog}.{self.silver_db}.clean_clinical_trials"
        )

        interventions_df = interventions_df.filter(F.col("interventions").isNotNull())

        interventions_df = interventions_df.withColumn(
            "intervention_raw",
            F.explode(F.split(F.col("interventions"), ","))
        )

        interventions_df = interventions_df.withColumn(
            "intervention",
            F.trim(F.col("intervention_raw"))
        ).drop("intervention_raw")

        interventions_df = (
            interventions_df
            .filter(F.col("intervention").isNotNull())
            .filter(F.col("intervention") != "")
            .select(
                "trial_id",
                "intervention",
                "intervention_description"
            )
            .distinct()
        )

        interventions_df.write.mode("overwrite").saveAsTable(
            f"{self.catalog}.{self.silver_db}.interventions"
        )

        spark.sql(f"OPTIMIZE {self.catalog}.{self.silver_db}.interventions")
        print("Done")


    def normalize(self):
        self.populate_organizations()
        self.populate_trials()
        self.populate_conditions()
        self.populate_interventions()
    