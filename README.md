# Clinical Trials Data Pipeline

## Overview

This project is a Databricks/PySpark prototype for processing public clinical trials data from Kaggle.

The goal is to ingest raw clinical trials data, clean and standardize it, model it into analytical tables, and create gold-layer reporting views that answer the main analytical questions from the technical challenge.

The solution uses a Bronze/Silver/Gold architecture:

```text
Kaggle dataset
   ↓
Bronze: raw ingestion
   ↓
Silver: cleaning and analytical tables
   ↓
Gold: reporting views
```

This project focuses on building a clear, working end-to-end prototype rather than a fully productionized clinical data platform.

---

## Tech Stack

- Databricks
- PySpark
- Delta tables
- Unity Catalog
- Kaggle CLI

---

## Project Structure

```text
src/
├── 00-pipeline-orchestration.py
├── 01-config-setup.py
├── 02-bronze.py
├── 03-silver.py
└── 04-gold.py
```

| File | Purpose |
|---|---|
| `00-pipeline-orchestration.py` | Main entry point. Runs setup, bronze, silver, and gold stages in order. |
| `01-config-setup.py` | Creates the catalog, schemas, volume, and table definitions. |
| `02-bronze.py` | Downloads/loads the Kaggle dataset and writes raw data to bronze. |
| `03-silver.py` | Cleans the raw data and creates silver analytical tables. |
| `04-gold.py` | Creates gold reporting views. |

---

## How to Run

### Prerequisites

This project is designed to run in Databricks with Unity Catalog enabled.

Required:

- Databricks workspace
- Unity Catalog enabled
- A cluster with PySpark support
- Kaggle API access

---

### Run the Pipeline

Run the orchestration notebook:

```text
00-pipeline-orchestration.py
```

The orchestration notebook executes:

```text
1. Setup catalog, schemas, volume, and tables
2. Ingest raw Kaggle data into bronze
3. Clean and model data into silver
4. Create gold analytical views
5. Print created objects and record counts
```

Target catalog used in this prototype:

```text
clinical_trials_dev
```

Schemas created:

```text
clinical_trials_dev.bronze
clinical_trials_dev.silver
clinical_trials_dev.gold
```

At the end of the run, the orchestration notebook prints a summary of created objects and record counts for the main tables.

---

## Orchestration Details

The pipeline is orchestrated by `00-pipeline-orchestration.py`.

The orchestration notebook is responsible for running each stage in the correct order and making sure the output of one layer is available to the next layer.

### Stage 1: Setup

Runs:

```text
01-config-setup.py
```

This stage creates the required Databricks objects:

- Unity Catalog catalog
- Bronze, silver, and gold schemas
- Raw data volume
- Bronze raw table
- Silver tables
- Gold schema for reporting views

The setup class centralizes the catalog and schema names so the other stages can use the same environment consistently.

---

### Stage 2: Bronze Ingestion

Runs:

```text
02-bronze.py
```

This stage ingests the raw clinical trials dataset from Kaggle and writes it to:

```text
clinical_trials_dev.bronze.raw_clinical_trials
```

The bronze layer preserves the source structure as much as possible and adds ingestion metadata such as:

- Source file
- Ingestion timestamp
- Batch ID

For this prototype, the dataset is limited to a manageable number of rows to keep runtime reasonable in the free Databricks environment.

---

### Stage 3: Silver Cleaning and Modeling

Runs:

```text
03-silver.py
```

This stage reads from bronze, cleans the data, and writes structured silver tables.

Main transformations include:

- Standardizing column names to lowercase snake_case
- Trimming whitespace
- Replacing known missing-value strings with nulls
- Parsing start dates
- Removing duplicate trial records
- Generating a deterministic `trial_id`
- Creating simplified analytical tables for trials, organizations, conditions, and interventions

---

### Stage 4: Gold Analytical Views

Runs:

```text
04-gold.py
```

This stage creates reporting views on top of the silver tables.

The gold views are intended to be the business-facing layer of the pipeline.

---

## Pipeline Layers

## Bronze

Table:

```text
clinical_trials_dev.bronze.raw_clinical_trials
```

Purpose:

- Store raw clinical trial data with minimal transformation
- Preserve ingestion metadata
- Provide a reproducible starting point for downstream processing

---

## Silver

Tables:

```text
clinical_trials_dev.silver.clean_clinical_trials
clinical_trials_dev.silver.organizations
clinical_trials_dev.silver.trials
clinical_trials_dev.silver.conditions
clinical_trials_dev.silver.interventions
```

### `clean_clinical_trials`

Cleaned version of the raw dataset.

Includes:

- Standardized column names
- Cleaned missing values
- Parsed dates
- Generated `trial_id`
- Ingestion metadata from bronze

### `organizations`

Stores distinct organizations and organization classes.

Main fields:

```text
organization_full_name
organization_class
```

### `trials`

Stores trial-level information.

Main fields:

```text
trial_id
organization_full_name
brief_title
full_title
responsible_party
overall_status
start_date
standard_age
primary_purpose
study_type
phases
```

### `conditions`

Stores trial-condition relationships.

Main fields:

```text
trial_id
condition
```

### `interventions`

Stores trial-intervention relationships.

Main fields:

```text
trial_id
intervention
intervention_description
```

---

## Primary Key Strategy

The source dataset does not provide a reliable primary key for every row.

To support joins and reporting, the pipeline generates a deterministic `trial_id` using a SHA-256 hash of selected stable fields:

```text
organization_full_name
full_title
start_date
```

This gives each trial a repeatable identifier across runs.

For this prototype, this combination is treated as stable enough to distinguish trials. In a production system, I would prefer a source-provided clinical trial identifier where available and would add stronger duplicate detection checks.

---

## Gold

Views:

```text
clinical_trials_dev.gold.total_trials_per_organization
clinical_trials_dev.gold.total_trials_per_intervention
clinical_trials_dev.gold.total_trials_per_condition
clinical_trials_dev.gold.total_trials_by_phase_and_study_type
```

The gold layer is designed to answer the main analytical questions from the challenge.

| Challenge question | Gold view | How it answers the question |
|---|---|---|
| How many trials by study type and phase? | `total_trials_by_phase_and_study_type` | Groups trials by `phases` and `study_type`, then counts distinct `trial_id` values. |
| What are the most common conditions being studied? | `total_trials_per_condition` | Counts distinct trials for each condition and orders by the highest number of trials. |
| Which interventions appear most often in completed trials? | `total_trials_per_intervention` | Counts distinct completed trials by intervention. |
| Which organizations are associated with the most trials? | `total_trials_per_organization` | Counts distinct trials by organization. |
| Timeline analysis of study durations | Not implemented | The selected dataset does not include a reliable end/completion date, so duration analysis was documented as a limitation rather than calculated from incomplete data. |

Where appropriate, gold views use `COUNT(DISTINCT trial_id)` to reduce overcounting caused by multi-value fields such as conditions and interventions.

### Note on Study Duration Analysis

The challenge suggests timeline analysis of study durations. In the selected dataset, I did not find a reliable completion or end-date field that could be used together with `start_date` to calculate trial duration.

Because of that, I did not create a duration-based gold view. Instead of deriving an unreliable metric, I chose to document this as a limitation.

A production version would require a trusted end date, completion date, or official trial milestone date before calculating study duration.

### Note on Geographic Distribution

Geographic distribution is not implemented in the current gold layer because the current simplified silver model focuses on the fields used in the selected analytical tables.

In a production version, I would add location-focused tables and gold views to analyze trials by country, region, city, or site.

---

## Data Model

The silver model is intentionally simple for this time-boxed prototype.

```text
clean_clinical_trials
   ├── organizations
   ├── trials
   ├── conditions
   └── interventions
```

| Table | Description |
|---|---|
| `clean_clinical_trials` | Cleaned version of the raw dataset with generated `trial_id`. |
| `organizations` | Distinct organizations and organization classes. |
| `trials` | Trial-level information such as title, status, start date, study type, and phases. |
| `conditions` | Trial-condition relationships using `trial_id`. |
| `interventions` | Trial-intervention relationships using `trial_id`. |

---

## Design Decisions and Trade-offs

### Medallion Architecture

I chose a Bronze/Silver/Gold architecture because I wanted to demonstrate how I would structure a data engineering pipeline beyond a single cleaning script.

The separation gives each layer a clear purpose:

- Bronze stores the raw ingested data.
- Silver applies cleaning, deduplication, and basic modeling.
- Gold exposes analytics-ready views.

This makes the pipeline easier to debug, rerun, and extend.

---

### Databricks, PySpark, Delta, and Unity Catalog

I used Databricks, PySpark, Delta tables, and Unity Catalog because these are tools I want to become stronger with and eventually use at an expert level.

For this challenge, they also fit the problem well because the pipeline needs structured ingestion, scalable transformations, managed tables, and clear separation between raw, cleaned, and reporting layers.

---

### Generated Trial ID

The source dataset did not provide a reliable unique identifier for every row, so I generated a deterministic `trial_id` using a SHA-256 hash.

This gives the pipeline a repeatable identifier that can be used across the silver and gold layers. A deterministic ID is useful because the same input record should produce the same `trial_id` across runs.

The hash is based on:

```text
organization_full_name
full_title
start_date
```

I chose these fields because together they felt like a natural way to identify a trial in this dataset. In a production system, I would prefer a source-provided clinical trial identifier where available, and I would add stronger duplicate detection checks.

---

### Simplified Normalization

For this prototype, conditions and interventions are modeled as exploded trial-level relationship tables:

```text
conditions: trial_id, condition
interventions: trial_id, intervention, intervention_description
```

I chose this approach mainly because of the time-boxed nature of the challenge. It supports the required analytics while keeping the implementation simple.

In a production version, I would further normalize these entities into dimension and bridge tables, for example:

```text
conditions
trial_conditions
interventions
trial_interventions
```

---

### Full Refresh

The current pipeline overwrites tables during each run. This keeps the prototype simple and easy to rerun from scratch.

In production, I would move toward incremental loading to reduce processing time and avoid rewriting unchanged data.

---

### Dataset Size Limit

The dataset is limited during the prototype because I used a free Databricks environment, which cannot efficiently process very large datasets.

This allowed me to focus on the pipeline structure, transformations, and analytics without running into unnecessary compute limits. With a larger cluster or production environment, the same approach could be extended to process more data.

---

### Gold Views

I created gold views instead of physical gold tables because the gold layer mainly contains simple reporting queries over silver data.

Views avoid duplicating data, stay up to date when the underlying silver tables are refreshed, and are sufficient for this prototype. In production, I would consider physical gold tables if the queries became expensive, heavily used, or needed to support dashboard performance requirements.

---

### Main Trade-off

The main trade-off was focusing on a working end-to-end pipeline rather than exhaustive data cleaning.

For example, intervention values are not fully standardized. As a result, values such as `Placebo` and `placebo` may be treated as separate interventions in `total_trials_per_intervention`.

Given more time, I would add stronger standardization rules, including lowercasing selected text fields, trimming punctuation, mapping equivalent values, and improving entity deduplication.

---

## Data Quality

Current data quality handling includes:

- Duplicate removal using selected stable fields
- Null handling for known missing-value strings
- Date parsing
- Whitespace cleanup
- Distinct trial counts in analytical views
- Final object and record-count summary in the orchestration notebook

Additional production checks would include:

- Required-field validation
- Duplicate `trial_id` checks
- Valid status checks
- Referential integrity checks
- Schema-change detection
- More detailed validation for dates and trial identifiers

---

## Categorical Field Handling and Constraints

In the silver layer, I intentionally identified several columns as categorical fields:

```python
self.categorical_cols = [
    "organization_class",
    "responsible_party",
    "overall_status",
    "standard_age",
    "primary_purpose",
    "study_type",
    "phases"
]
```

I treated these as categorical because they are not free-text descriptive fields like titles, conditions, interventions, or outcome descriptions. They represent controlled or semi-controlled values that are useful for filtering, grouping, validation, and reporting.

| Column | How it is used |
|---|---|
| `organization_class` | Describes the type of organization/sponsor. It is used in the organizations table and as a clustering column for `silver.organizations`. |
| `responsible_party` | Describes who is responsible for the study, such as sponsor or principal investigator. |
| `overall_status` | Describes the trial lifecycle status. It is used in the gold intervention view to focus on completed trials. |
| `standard_age` | Describes the age group eligibility category. It is treated as categorical during cleaning, but not heavily modeled in this prototype. |
| `primary_purpose` | Describes the purpose of the trial, such as treatment, prevention, diagnostic, or screening. |
| `study_type` | Used directly in the gold view `total_trials_by_phase_and_study_type`. |
| `phases` | Used directly in the gold view `total_trials_by_phase_and_study_type`. |

### Cleaning Logic for Categorical Fields

During cleaning, known missing-value strings are converted to `NULL`, for example:

```text
unknown
null
NaN
NA
N/A
No phases listed
```

The `phases` column has special handling because `NA` can be meaningful for clinical trial phases. In this prototype, `NA` is converted to `NOT_APPLICABLE`, while values such as `UNKNOWN`, `NO PHASES LISTED`, and empty strings are treated as missing.

This avoids mixing truly missing phase values with trials where a phase may not apply.

### Check Constraints

In the setup layer, I defined check constraints for the most controlled categorical fields in `silver.clean_clinical_trials`.

The constrained fields are:

```text
organization_class
responsible_party
overall_status
primary_purpose
study_type
```

The constraints are designed to make the expected domain values explicit.

| Column | Expected values captured by the constraint |
|---|---|
| `organization_class` | `OTHER`, `INDUSTRY`, `NIH`, `OTHER_GOV`, `NETWORK`, `FED`, `INDIV` |
| `responsible_party` | `SPONSOR`, `PRINCIPAL_INVESTIGATOR`, `SPONSOR_INVESTIGATOR` |
| `overall_status` | `COMPLETED`, `TERMINATED`, `NOT_YET_RECRUITING`, `RECRUITING`, `ACTIVE_NOT_RECRUITING`, `WITHDRAWN`, `SUSPENDED`, `ENROLLING_BY_INVITATION`, `APPROVED_FOR_MARKETING`, `WITHHELD`, `NO_LONGER_AVAILABLE`, `AVAILABLE`, `TEMPORARILY_NOT_AVAILABLE` |
| `primary_purpose` | `TREATMENT`, `SUPPORTIVE_CARE`, `BASIC_SCIENCE`, `HEALTH_SERVICES_RESEARCH`, `PREVENTION`, `DIAGNOSTIC`, `OTHER`, `DEVICE_FEASIBILITY`, `SCREENING`, `ECT` |
| `study_type` | `INTERVENTIONAL`, `OBSERVATIONAL`, `EXPANDED_ACCESS` |

The constraints allow `NULL` values because the source dataset contains real-world missing or incomplete fields. Instead of rejecting those records immediately, the pipeline keeps them available for analysis while still documenting the valid values when present.

I did not apply strict constraints to `standard_age` and `phases` in this prototype. These fields can be multi-valued or inconsistently represented in the source data, so I kept them less strict to avoid overfitting the schema too early. In a production version, I would first profile all valid values, standardize them, and then add stronger constraints or separate lookup tables.

These categorical constraints help document domain expectations directly in the database design and provide a first layer of data quality control for the silver layer.

---

## Limitations

This is a prototype, not a production-ready system.

Known limitations:

- Conditions and interventions are not fully normalized into dimensions.
- The selected dataset does not include a reliable end/completion date, so study-duration analysis is not implemented.
- Geographic distribution is not implemented in the current gold layer (it is done on organization level).
- The pipeline is run as a notebook workflow rather than a scheduled production job.
- Testing is limited to basic execution and row-count checks.
- No incremental loading.
- Intervention names are not fully standardized, so casing differences such as `Placebo` and `placebo` may appear as separate values.

---

## Future Improvements

Given more time, I would add:

- Incremental loading
- More complete normalization of outcomes, phases, conditions, locations, and interventions
- Stronger data quality checks
- Unit tests for transformation logic
- Databricks Workflows.
- Monitoring and alerting
- Additional gold views for geographic distribution (if a table exists linking the organization with a city/country)
- Additional gold views for duration/timeline analysis if reliable end-date fields are available (if not we can use "ingested at" as an approximation)
- CI/CD deployment
- Role-based access control through Unity Catalog

---

## Bonus Questions

### 1. Scalability: How would this handle 100x more data?

I would replace full overwrite loads with incremental processing, partition or cluster large Delta tables by common filter fields, optimize joins, and run the pipeline through a scheduled orchestrator with retries and alerts.

For larger data volumes, I would also separate ingestion, transformation, and reporting jobs so they could be scaled independently.

### 2. Data Quality: What additional validation rules would be useful?

Useful checks would include:

- Required fields
- Valid date ranges
- Valid trial statuses
- Duplicate trial detection
- Schema-change detection
- Referential integrity between trials, conditions, and interventions
- Standardization of intervention and condition names
- Checks for invalid or unexpected null values

### 3. Compliance: What if this were a GxP environment?

A GxP environment would require stronger auditability, validation evidence, controlled deployments, access controls, documented lineage, formal change management, and retention policies.

I would also add formal test evidence, approval workflows, versioned releases, and stricter documentation around data transformations.

### 4. Monitoring: How would this be monitored in production?

I would monitor:

- Pipeline failures
- Runtime duration
- Row counts by layer
- Null rates for key fields
- Duplicate IDs
- Schema changes
- Data freshness
- Data quality failures

Alerts could be sent through Databricks Workflows, email, Slack, or another monitoring platform.

### 5. Security: What security measures would be needed?

I would store credentials in Databricks secrets, restrict access with Unity Catalog permissions, avoid hardcoded secrets, enforce least-privilege access, encrypt data, and mask sensitive fields if patient-level data were introduced.

I would also maintain audit logs for access to sensitive data.

---

## AI Assistance

AI assistance was used to help review the approach, identify potential issues, and improve documentation wording.

The final design decisions, trade-offs, and implementation choices were reviewed and understood by me.

---

## Time Allocation

Approximate time spent: 10 hours.

```text
Dataset exploration and understanding: 1 hour
Architecture and schema design: 1.5 hours
Bronze ingestion: 1.5 hours
Silver cleaning and modeling: 2 hours
Gold analytical views: 1 hour
Debugging and refactoring: 1.5 hours
README and documentation: 1.5 hours
```

---

## Final Note

This solution focuses on a working end-to-end prototype rather than a fully productionized system.

The main goal was to demonstrate:

- Data ingestion
- Data cleaning
- Basic data modeling
- Analytical view creation
- Pipeline orchestration
- Clear documentation of design decisions and trade-offs
