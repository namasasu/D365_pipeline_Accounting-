# Databricks notebook source
# DBTITLE 1,Afrenergy Finance Data Pipeline README
# MAGIC %md
# MAGIC # Afrenergy Finance Data Pipeline
# MAGIC
# MAGIC A Databricks Lakeflow Spark Declarative Pipeline for generating and managing synthetic Microsoft Dynamics 365 Finance & Operations (D365 F&O) data for testing and development purposes.
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This pipeline creates realistic synthetic data for 10 core D365 Finance & Operations tables, enabling testing and development without requiring access to production BYOD (Bring Your Own Database) credentials. The generated data mimics real-world financial and operational patterns for a solar energy company.
# MAGIC
# MAGIC ## Features
# MAGIC
# MAGIC * **Reproducible synthetic data generation** with controlled randomization
# MAGIC * **10 interconnected D365 F&O tables** with referential integrity
# MAGIC * **Unity Catalog integration** for centralized data governance
# MAGIC * **Medallion architecture ready** for Bronze/Silver/Gold transformations
# MAGIC * **Time-series data** spanning 2024-2026 with realistic temporal relationships
# MAGIC
# MAGIC ## Generated Tables
# MAGIC
# MAGIC | Table | Records | Description |
# MAGIC | --- | --- | --- |
# MAGIC | `mainaccount` | 150 | Chart of accounts (Assets, Liabilities, Equity, Revenue, Expenses, COGS) |
# MAGIC | `dimensionattributevalue` | 35+ | Financial dimensions (Department, CostCenter, Location, BusinessUnit) |
# MAGIC | `exchangerate` | 1,460 | Daily currency exchange rates (USD, EUR, GBP, ZAR) for 365 days |
# MAGIC | `custtable` | 500 | Customer master data across 5 African countries |
# MAGIC | `custinvoicejour` | 800 | Customer invoices with payment terms and multi-currency support |
# MAGIC | `projtable` | 200 | Project master data (Time & Material, Fixed Price, Internal, etc.) |
# MAGIC | `projtransposting` | 1,000 | Project transactions (Labor, Material, Expenses, Revenue) |
# MAGIC | `generaljournalentry` | 300 | General journal headers |
# MAGIC | `generaljournalaccountentry` | 600 | General journal lines with balanced debits/credits |
# MAGIC | `ledgerjournaltable` | 150 | Ledger journal headers |
# MAGIC
# MAGIC ## Target Schema
# MAGIC
# MAGIC ```
# MAGIC Catalog: solarafrica_finance
# MAGIC Schema: synthetic_data
# MAGIC ```
# MAGIC
# MAGIC All tables are created in `solarafrica_finance.synthetic_data` and can be easily referenced from downstream pipelines.
# MAGIC
# MAGIC ## Prerequisites
# MAGIC
# MAGIC * Databricks workspace with Unity Catalog enabled
# MAGIC * Access to create catalogs and schemas
# MAGIC * Cluster with DBR 13.3+ (recommended)
# MAGIC * Permissions to write to the target catalog
# MAGIC
# MAGIC ## Quick Start
# MAGIC
# MAGIC ### 1. Clone this Repository
# MAGIC
# MAGIC ```bash
# MAGIC git clone https://github.com/yourusername/afrenergy-pipeline.git
# MAGIC ```
# MAGIC
# MAGIC ### 2. Import to Databricks
# MAGIC
# MAGIC Import the notebook to your Databricks workspace:
# MAGIC * Navigate to **Workspace** → **Import**
# MAGIC * Select `explorations/generate_synthetic_data`
# MAGIC * Choose your target folder
# MAGIC
# MAGIC ### 3. Configure Target Location
# MAGIC
# MAGIC Update the configuration section in Cell 1 if needed:
# MAGIC
# MAGIC ```python
# MAGIC CATALOG = "solarafrica_finance"
# MAGIC SCHEMA = "synthetic_data"
# MAGIC ```
# MAGIC
# MAGIC ### 4. Run the Notebook
# MAGIC
# MAGIC Execute both cells in sequence:
# MAGIC * **Cell 1**: Generates tables 1-4 (MainAccount, Dimensions, ExchangeRate, Customers)
# MAGIC * **Cell 2**: Generates tables 5-10 (Invoices, Projects, Transactions, Journals)
# MAGIC
# MAGIC ## Data Characteristics
# MAGIC
# MAGIC ### Temporal Coverage
# MAGIC * **Date range**: January 1, 2024 → June 30, 2026
# MAGIC * **Exchange rates**: Daily granularity for 365 days (2025)
# MAGIC * **Transactions**: Realistic created/modified timestamps with proper sequencing
# MAGIC
# MAGIC ### Geographic Scope
# MAGIC * **Primary region**: Southern Africa (ZA, BW, NA, ZM, MZ)
# MAGIC * **Currencies**: ZAR (primary), USD, EUR, GBP
# MAGIC * **Company**: Solar energy focus with cross-industry customers
# MAGIC
# MAGIC ### Data Integrity
# MAGIC * Foreign key relationships maintained (customers → invoices → projects)
# MAGIC * Balanced journal entries (debits = credits)
# MAGIC * Realistic business rules (modified date ≥ created date, due date > invoice date)
# MAGIC * 10% blocked customers for testing filtering logic
# MAGIC
# MAGIC ## Pipeline Integration
# MAGIC
# MAGIC ### Reading Synthetic Data in Pipelines
# MAGIC
# MAGIC **Python (Streaming Table)**
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC @dp.table()
# MAGIC def bronze_customers():
# MAGIC     return spark.readStream.table("solarafrica_finance.synthetic_data.custtable")
# MAGIC ```
# MAGIC
# MAGIC **SQL (Materialized View)**
# MAGIC ```sql
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW silver_customer_summary AS
# MAGIC SELECT 
# MAGIC     CUSTGROUP,
# MAGIC     COUNTRYREGIONID,
# MAGIC     COUNT(*) as customer_count,
# MAGIC     SUM(CASE WHEN BLOCKED = 1 THEN 1 ELSE 0 END) as blocked_count
# MAGIC FROM solarafrica_finance.synthetic_data.custtable
# MAGIC GROUP BY CUSTGROUP, COUNTRYREGIONID
# MAGIC ```
# MAGIC
# MAGIC ## Project Structure
# MAGIC
# MAGIC ```
# MAGIC afrenergy-pipeline/
# MAGIC ├── explorations/
# MAGIC │   └── generate_synthetic_data        # Main data generation notebook
# MAGIC ├── transformations/                    # Pipeline transformations (add yours here)
# MAGIC │   ├── bronze/                        # Raw data ingestion
# MAGIC │   ├── silver/                        # Cleaned/validated data
# MAGIC │   └── gold/                          # Business-level aggregations
# MAGIC └── README.md                          # This file
# MAGIC ```
# MAGIC
# MAGIC ## Use Cases
# MAGIC
# MAGIC * **Pipeline development and testing** without production data access
# MAGIC * **Performance benchmarking** with realistic data volumes
# MAGIC * **Training and demos** for D365 F&O analytics
# MAGIC * **CI/CD testing** with reproducible datasets
# MAGIC * **Schema evolution testing** with version-controlled data
# MAGIC
# MAGIC ## Customization
# MAGIC
# MAGIC ### Adjust Record Volumes
# MAGIC
# MAGIC Modify the range parameters in each table generation section:
# MAGIC
# MAGIC ```python
# MAGIC # Increase customers from 500 to 1000
# MAGIC for i in range(1000):  # Changed from 500
# MAGIC     ...
# MAGIC ```
# MAGIC
# MAGIC ### Add Custom Dimensions
# MAGIC
# MAGIC Extend the dimension types in section 2:
# MAGIC
# MAGIC ```python
# MAGIC dim_types = [
# MAGIC     ("Department", ["FIN", "HR", "IT", "OPS", "SALES", "MKT"]),
# MAGIC     ("CostCenter", [f"CC{i:03d}" for i in range(1, 21)]),
# MAGIC     ("Location", ["JNB", "CPT", "DBN", "PTA", "PLZ"]),
# MAGIC     ("BusinessUnit", ["BU01", "BU02", "BU03", "BU04"]),
# MAGIC     ("Region", ["North", "South", "East", "West"]),  # Add your own
# MAGIC ]
# MAGIC ```
# MAGIC
# MAGIC ### Change Date Ranges
# MAGIC
# MAGIC Update the timestamp generation function:
# MAGIC
# MAGIC ```python
# MAGIC generate_timestamps(num_rows, start_date="2023-01-01", end_date="2026-12-31")
# MAGIC ```
# MAGIC
# MAGIC ## Contributing
# MAGIC
# MAGIC Contributions are welcome! Please:
# MAGIC
# MAGIC 1. Fork the repository
# MAGIC 2. Create a feature branch (`git checkout -b feature/new-table`)
# MAGIC 3. Add your changes with tests
# MAGIC 4. Submit a pull request
# MAGIC
# MAGIC ## License
# MAGIC
# MAGIC MIT License - see LICENSE file for details
# MAGIC
# MAGIC ## Support
# MAGIC
# MAGIC For issues or questions:
# MAGIC * Open an issue on GitHub
# MAGIC * Contact: tatendanamasasu514@gmail.com
# MAGIC
# MAGIC ## Acknowledgments
# MAGIC
# MAGIC Built for Afrenergy using Databricks Lakeflow and Unity Catalog.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Note**: This generates synthetic data for testing purposes only. Do not use this data for production financial reporting or compliance purposes.
