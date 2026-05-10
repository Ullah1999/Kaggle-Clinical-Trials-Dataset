# Databricks notebook source
# MAGIC %run ./01-config-setup

# COMMAND ----------

# DBTITLE 1,Gold Class
class Gold():
    def __init__(self, env):        
        self.setup = Setup(env)
        self.catalog = self.setup.catalog
        self.gold_db = self.setup.gold_db
        self.silver_db = self.setup.silver_db
        spark.sql(f"USE {self.catalog}.{self.gold_db}")

    def total_trials_per_organization_view(self):
        """Creates a view showing total trials per organization."""
        view_name = f"{self.catalog}.{self.gold_db}.total_trials_per_organization"
        
        query = f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT
            organization_full_name,
            COUNT(DISTINCT trial_id) AS total_trials_per_organization
        FROM {self.catalog}.{self.silver_db}.trials
        GROUP BY organization_full_name
        ORDER BY total_trials_per_organization DESC
        """
        
        spark.sql(query)
        print(f"Created view: {view_name}")

    def total_trials_per_intervention_view(self):
        """Creates a view showing total completed trials per intervention."""
        view_name = f"{self.catalog}.{self.gold_db}.total_trials_per_intervention"
        
        query = f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT
            i.intervention,
            COUNT(DISTINCT t.trial_id) AS total_trials_per_intervention
        FROM {self.catalog}.{self.silver_db}.trials AS t
        LEFT JOIN {self.catalog}.{self.silver_db}.interventions AS i
            ON t.trial_id = i.trial_id
        WHERE t.overall_status = 'COMPLETED' AND i.intervention IS NOT NULL
        GROUP BY i.intervention
        ORDER BY total_trials_per_intervention DESC
        """
        
        spark.sql(query)
        print(f"Created view: {view_name}")

    def total_trials_per_condition_view(self):
        """Creates a view showing total trials per condition."""
        view_name = f"{self.catalog}.{self.gold_db}.total_trials_per_condition"
        
        query = f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT 
            condition, 
            COUNT(DISTINCT trial_id) AS total_trials
        FROM {self.catalog}.{self.silver_db}.conditions
        GROUP BY condition
        ORDER BY total_trials DESC
        """
        
        spark.sql(query)
        print(f"Created view: {view_name}")

    def total_trials_by_phase_and_study_type_view(self):
        """Creates a view showing total trials by phase and study type."""
        view_name = f"{self.catalog}.{self.gold_db}.total_trials_by_phase_and_study_type"
        
        query = f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT 
            phases,
            study_type,
            COUNT(DISTINCT trial_id) AS total_count
        FROM {self.catalog}.{self.silver_db}.trials
        GROUP BY phases, study_type
        ORDER BY phases, study_type
        """
        
        spark.sql(query)
        print(f"Created view: {view_name}")