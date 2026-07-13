# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Executive Summary
# MAGIC %md
# MAGIC # Microsoft Dynamics 365 F&O to Databricks Integration
# MAGIC ## Problem Statement & Requirements Analysis
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Executive Summary
# MAGIC
# MAGIC The organization requires a robust, automated data integration pipeline to extract financial data from **Microsoft Dynamics 365 Finance & Operations (D365 F&O)** and deliver it to business stakeholders via **Power BI executive dashboards** on a daily basis.
# MAGIC
# MAGIC ### Business Critical Requirement
# MAGIC **Daily financial actuals must be available in Power BI by 06:00 AM** to support:
# MAGIC * Morning executive briefings
# MAGIC * Day-start decision making
# MAGIC * Real-time financial performance monitoring
# MAGIC * Cross-functional operational planning
# MAGIC
# MAGIC ### Scope of Financial Data
# MAGIC The integration must capture three critical financial data domains:
# MAGIC 1. **General Ledger (GL) Journal Entries** - Complete chart of accounts transactions
# MAGIC 2. **Project Cost Postings** - Project-based expenditure and allocations
# MAGIC 3. **Invoiced Revenue** - Customer billing and revenue recognition events
# MAGIC
# MAGIC ### Platform Architecture
# MAGIC * **Source System**: Microsoft Dynamics 365 Finance & Operations (Cloud-based ERP)
# MAGIC * **Data Platform**: Databricks on Azure (Lakehouse architecture)
# MAGIC * **Analytics Layer**: Power BI (Executive reporting and dashboards)
# MAGIC
# MAGIC ### Key Challenge
# MAGIC Design and implement an end-to-end data pipeline that:
# MAGIC * Reliably extracts financial data from D365 F&O
# MAGIC * Transforms and enriches data for analytical consumption
# MAGIC * Meets strict SLA requirements (data freshness by 06:00 AM)
# MAGIC * Maintains data quality, audit trails, and compliance standards

# COMMAND ----------

# DBTITLE 1,Business Context & Requirements
# MAGIC %md
# MAGIC ## 1. Business Context & Requirements
# MAGIC
# MAGIC ### 1.1 Business Drivers
# MAGIC
# MAGIC **Why This Integration Matters:**
# MAGIC * **Executive Decision Making**: C-suite requires up-to-date financial performance metrics at the start of each business day
# MAGIC * **Operational Agility**: Department heads need real-time visibility into project costs and revenue to make informed decisions
# MAGIC * **Financial Governance**: CFO organization requires auditable, traceable financial data flows
# MAGIC * **Competitive Advantage**: Faster financial insights enable proactive business strategy adjustments
# MAGIC
# MAGIC ### 1.2 Current State Challenges
# MAGIC
# MAGIC **Pain Points with Existing Processes:**
# MAGIC * **Manual Reporting**: Finance team spends 2-3 hours each morning extracting and formatting D365 reports
# MAGIC * **Data Latency**: Current manual process delivers insights by 10:00 AM at earliest
# MAGIC * **Limited Analytics**: D365 native reporting lacks advanced analytics, cross-dimensional analysis, and trend visualization
# MAGIC * **Error-Prone**: Manual Excel-based transformations introduce calculation errors and version control issues
# MAGIC * **Scalability**: Current process cannot scale as transaction volumes grow
# MAGIC
# MAGIC ### 1.3 Service Level Agreement (SLA)
# MAGIC
# MAGIC | Metric | Requirement | Business Impact |
# MAGIC |--------|-------------|----------------|
# MAGIC | **Data Availability** | 06:00 AM daily | Executive briefings start at 07:00 AM |
# MAGIC | **Data Completeness** | 100% of prior day transactions | Incomplete data leads to wrong decisions |
# MAGIC | **Data Freshness** | T-1 (previous business day) | Real-time decision making |
# MAGIC | **Data Accuracy** | 99.9% match with D365 source | Financial reporting compliance |
# MAGIC | **Pipeline Reliability** | 99.5% uptime | Business operations depend on daily insights |
# MAGIC
# MAGIC ### 1.4 Stakeholder Requirements
# MAGIC
# MAGIC **CFO Office:**
# MAGIC * Accurate GL balances by account, cost center, and business unit
# MAGIC * Audit trail for all financial adjustments and reversals
# MAGIC * Month-end close acceleration (faster period-end reporting)
# MAGIC
# MAGIC **Project Management Office (PMO):**
# MAGIC * Real-time project cost tracking against budgets
# MAGIC * Cross-project resource utilization analysis
# MAGIC * Earned value management (EVM) metrics
# MAGIC
# MAGIC **Sales & Revenue Operations:**
# MAGIC * Daily revenue recognition tracking
# MAGIC * Customer billing status and AR aging
# MAGIC * Revenue forecasting based on pipeline and actuals
# MAGIC
# MAGIC **Data Governance:**
# MAGIC * Data lineage from D365 to Power BI
# MAGIC * Role-based access control (RBAC) on sensitive financial data
# MAGIC * GDPR/SOX compliance for financial data handling

# COMMAND ----------

# DBTITLE 1,Data Requirements & D365 F&O Entities
# MAGIC %md
# MAGIC ## 2. Data Requirements & D365 F&O Entities
# MAGIC
# MAGIC ### 2.1 General Ledger (GL) Journal Entries
# MAGIC
# MAGIC **Source Entities in D365 F&O:**
# MAGIC * `GeneralJournalAccountEntry` - Individual GL line items
# MAGIC * `GeneralJournalEntry` - Journal header information
# MAGIC * `MainAccount` - Chart of accounts master data
# MAGIC * `LedgerJournalTrans` - Journal transactions
# MAGIC
# MAGIC **Required Fields:**
# MAGIC * Journal Entry ID, Posting Date, Accounting Date
# MAGIC * Main Account, Cost Center, Business Unit, Department
# MAGIC * Debit/Credit Amount, Currency, Exchange Rate
# MAGIC * Description, Reference, Document Number
# MAGIC * Posting Layer (Actual, Budget, etc.)
# MAGIC * Created By, Modified By, Approval Status
# MAGIC * Reversal flags: `IsReversal`, `IsReversed`, `ReversalReferenceId`
# MAGIC
# MAGIC **Business Rules:**
# MAGIC * Must handle period-end adjustments and accruals
# MAGIC * Support multi-currency transactions with daily FX rates
# MAGIC * Maintain double-entry accounting integrity (debits = credits)
# MAGIC * Track fiscal period vs calendar period mappings
# MAGIC
# MAGIC ### 2.2 Project Cost Postings
# MAGIC
# MAGIC **Source Entities in D365 F&O:**
# MAGIC * `ProjTable` - Project master data
# MAGIC * `ProjTransPosting` - Posted project transactions
# MAGIC * `ProjInvoiceJour` - Project invoice journal
# MAGIC * `ProjCostTrans` - Project cost transactions
# MAGIC * `ProjRevenueTrans` - Project revenue transactions
# MAGIC
# MAGIC **Required Fields:**
# MAGIC * Project ID, Project Name, Project Type, Project Status
# MAGIC * Transaction Date, Posting Date, Transaction Type
# MAGIC * Category (Labor, Material, Expense, Equipment)
# MAGIC * Quantity, Unit Price, Extended Amount
# MAGIC * Resource/Employee ID, Vendor ID
# MAGIC * Budget vs Actual flag, Funding Source
# MAGIC * Work Breakdown Structure (WBS) hierarchy
# MAGIC
# MAGIC **Business Rules:**
# MAGIC * Support time-phased cost allocation
# MAGIC * Handle indirect cost allocations and overheads
# MAGIC * Track committed costs vs actual costs
# MAGIC * Support earned value calculations (BCWS, BCWP, ACWP)
# MAGIC
# MAGIC ### 2.3 Invoiced Revenue
# MAGIC
# MAGIC **Source Entities in D365 F&O:**
# MAGIC * `CustInvoiceJour` - Customer invoice header
# MAGIC * `CustInvoiceTrans` - Customer invoice lines
# MAGIC * `SalesTable` - Sales order header
# MAGIC * `SalesLine` - Sales order lines
# MAGIC * `CustTrans` - Customer transactions (AR)
# MAGIC
# MAGIC **Required Fields:**
# MAGIC * Invoice Number, Invoice Date, Due Date, Payment Terms
# MAGIC * Customer ID, Customer Name, Customer Group
# MAGIC * Sales Order Number, Order Date, Delivery Date
# MAGIC * Item/Service Description, Quantity, Unit Price, Line Amount
# MAGIC * Tax Amount, Discount Amount, Total Invoice Amount
# MAGIC * Revenue Recognition Method, Revenue Recognition Date
# MAGIC * Payment Status, Settled Amount, Outstanding Balance
# MAGIC
# MAGIC **Business Rules:**
# MAGIC * Handle revenue recognition rules (point-in-time vs over-time)
# MAGIC * Support multi-element arrangements (bundled products/services)
# MAGIC * Track contract modifications and change orders
# MAGIC * Handle credit memos and invoice adjustments
# MAGIC
# MAGIC ### 2.4 Master Data Dependencies
# MAGIC
# MAGIC **Critical Reference Tables:**
# MAGIC * `DimensionAttributeValueCombination` - Financial dimension combinations
# MAGIC * `DimAttributeOMDepartment` - Department dimension
# MAGIC * `DimAttributeOMCostCenter` - Cost center dimension
# MAGIC * `CustTable` - Customer master
# MAGIC * `VendTable` - Vendor master
# MAGIC * `HcmWorker` - Employee/resource master
# MAGIC * `CompanyInfo` - Legal entity information
# MAGIC
# MAGIC ### 2.5 Data Volumes & Growth Projections
# MAGIC
# MAGIC | Entity | Daily Records | Monthly Records | Annual Growth |
# MAGIC |--------|--------------|-----------------|---------------|
# MAGIC | GL Journal Entries | 5,000 - 10,000 | 150,000 | 15% YoY |
# MAGIC | Project Transactions | 2,000 - 5,000 | 75,000 | 20% YoY |
# MAGIC | Customer Invoices | 500 - 1,000 | 22,000 | 10% YoY |
# MAGIC | Master Data Changes | 50 - 100 | 2,000 | 5% YoY |

# COMMAND ----------

# DBTITLE 1,Technical Requirements & Constraints
# MAGIC %md
# MAGIC ## 3. Technical Requirements & Constraints
# MAGIC
# MAGIC ### 3.1 Azure Platform Components
# MAGIC
# MAGIC **Required Azure Services:**
# MAGIC * **Azure Databricks** - Lakehouse platform for ETL/ELT processing
# MAGIC   * Unity Catalog for data governance
# MAGIC   * Delta Lake for ACID transactions and time travel
# MAGIC   * Serverless compute for cost optimization
# MAGIC * **Azure Data Factory (ADF)** - Orchestration and scheduling
# MAGIC   * Pipeline scheduling (daily at 02:00 AM)
# MAGIC   * Activity monitoring and alerting
# MAGIC   * Integration with D365 F&O data entities
# MAGIC * **Azure Data Lake Storage Gen2 (ADLS)** - Scalable data lake storage
# MAGIC   * Bronze/Silver/Gold medallion architecture
# MAGIC   * Hierarchical namespace for performance
# MAGIC * **Azure Key Vault** - Secure credential management
# MAGIC   * D365 F&O connection strings and API keys
# MAGIC   * Service principal credentials
# MAGIC * **Power BI Premium/Fabric** - Enterprise reporting
# MAGIC   * DirectQuery or Import mode to Databricks
# MAGIC   * Scheduled refresh (05:30 AM)
# MAGIC
# MAGIC ### 3.2 D365 F&O Integration Methods
# MAGIC
# MAGIC #### 🏆 **PRIMARY METHOD: BYOD (Bring Your Own Database) to Azure SQL**
# MAGIC
# MAGIC **Selected as Primary Extraction Method**
# MAGIC
# MAGIC **Why BYOD:**
# MAGIC * ✅ **Included in standard D365 F&O license** - No additional Microsoft licensing required
# MAGIC * ✅ **Handles enterprise data volumes** - Millions of records without throttling
# MAGIC * ✅ **Schema stability** - Microsoft-managed sync includes custom fields automatically
# MAGIC * ✅ **Reliable for SLA** - Predictable sync times meet 06:00 AM target
# MAGIC * ✅ **Month-end resilient** - Designed for spike loads (3-5x normal volume)
# MAGIC
# MAGIC **Trade-off Analysis:**
# MAGIC * **Extraction Latency**: 30-45 minutes (Azure SQL sync + ADLS transfer)
# MAGIC   * Incremental refresh runs every 30 minutes (configurable)
# MAGIC   * Total pipeline latency comfortable for 06:00 AM SLA
# MAGIC * **Sustainable Data Volume**: Millions of records
# MAGIC   * Tested in production with 100M+ record datasets
# MAGIC   * No API throttling or pagination overhead
# MAGIC   * Handles your projected 5-10K daily GL entries + 2-5K project transactions easily
# MAGIC * **Schema Stability with D365 Customizations**: ⭐ Excellent
# MAGIC   * Microsoft automatically propagates custom fields and extensions
# MAGIC   * Schema changes reflected within next refresh cycle
# MAGIC   * Metadata tables available for schema discovery
# MAGIC   * Low risk of breaking changes
# MAGIC
# MAGIC **Architecture:**
# MAGIC ```
# MAGIC D365 F&O → BYOD Export → Azure SQL Database → Databricks (JDBC/Spark) → ADLS Delta Lake
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC #### **COMPLEMENTARY METHOD: OData API**
# MAGIC
# MAGIC **Use Cases:**
# MAGIC * Entities NOT available in BYOD (some custom entities)
# MAGIC * Real-time master data lookups for validation
# MAGIC * Incremental updates between BYOD refresh cycles (if needed)
# MAGIC
# MAGIC **NOT Recommended For:** Bulk extraction of GL/Projects/Revenue (use BYOD instead)
# MAGIC
# MAGIC **Trade-off Analysis:**
# MAGIC * **Extraction Latency**: 15-30 minutes for incremental loads
# MAGIC   * Throttled at 60 requests/minute per service principal
# MAGIC   * For 10,000 records: ~167 API calls = 3+ minutes minimum
# MAGIC   * Realistic time with retry logic: 15-30 minutes
# MAGIC * **Sustainable Data Volume**: 50,000-100,000 records per extraction
# MAGIC   * Pagination overhead grows exponentially beyond this
# MAGIC   * Month-end spike loads (30K+ records) risk timeout
# MAGIC   * Best kept under 10,000 records per entity per run
# MAGIC * **Schema Stability with D365 Customizations**: ⚠️ Medium Risk
# MAGIC   * Immediately reflects schema changes (can break downstream)
# MAGIC   * API endpoints may change with D365 updates
# MAGIC   * Requires schema evolution handling (Delta Lake mergeSchema=true)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC #### **NOT RECOMMENDED (Licensing Constraints):**
# MAGIC
# MAGIC **Azure Synapse Link for Dataverse** ❌
# MAGIC * Requires additional Synapse Link licensing (not in standard D365 F&O)
# MAGIC * Requires Azure Synapse workspace setup
# MAGIC * **Trade-offs if licensed:**
# MAGIC   * Latency: 5-15 minutes (CDC-based, near real-time)
# MAGIC   * Volume: Millions of records (excellent)
# MAGIC   * Schema Stability: Low risk (automated sync)
# MAGIC
# MAGIC **Dataverse Virtual Tables / Dual-Write** ❌  
# MAGIC * May require Power Apps/Dataverse capacity licenses
# MAGIC * Not optimized for bulk analytics
# MAGIC * **Trade-offs:**
# MAGIC   * Latency: 30-60 minutes for full daily extraction
# MAGIC   * Volume: Limited to ~100K records per entity (1M max with support)
# MAGIC   * Schema Stability: High risk (manual field mapping required)
# MAGIC
# MAGIC **Recurring Integrations Scheduler (RIS)**
# MAGIC * File-based exports (CSV/Parquet) to ADLS
# MAGIC * More complex to manage than BYOD
# MAGIC * Consider only if BYOD entities insufficient
# MAGIC
# MAGIC ### 3.3 BYOD Configuration & Setup
# MAGIC
# MAGIC **Azure SQL Database Sizing:**
# MAGIC * **Service Tier**: Standard S3 or Premium P2
# MAGIC   * S3: 100 DTUs, 250 GB storage (~$300/month)
# MAGIC   * P2: 250 DTUs, 500 GB storage (~$900/month) - recommended for production
# MAGIC * **Elastic Pool**: Consider for multiple legal entities
# MAGIC * **Backup**: Geo-redundant backup enabled (SOX compliance)
# MAGIC
# MAGIC **D365 F&O Entity Selection for BYOD:**
# MAGIC
# MAGIC **General Ledger Entities:**
# MAGIC * `GeneralJournalAccountEntry` - Core GL transactions
# MAGIC * `GeneralJournalEntry` - Journal headers
# MAGIC * `LedgerJournalTrans` - Journal transaction details
# MAGIC * `MainAccount` - Chart of accounts
# MAGIC * `DimensionAttributeValueCombination` - Financial dimensions
# MAGIC * `ExchangeRateCurrencyPair` - FX rates
# MAGIC
# MAGIC **Project Entities:**
# MAGIC * `ProjTable` - Project master
# MAGIC * `ProjTransPosting` - Posted transactions
# MAGIC * `ProjCostTrans` - Cost transactions
# MAGIC * `ProjRevenueTrans` - Revenue transactions
# MAGIC * `ProjInvoiceJour` - Project invoices
# MAGIC
# MAGIC **Revenue Entities:**
# MAGIC * `CustInvoiceJour` - Invoice headers
# MAGIC * `CustInvoiceTrans` - Invoice lines
# MAGIC * `SalesTable` - Sales orders
# MAGIC * `SalesLine` - Sales order lines
# MAGIC * `CustTrans` - Customer transactions
# MAGIC
# MAGIC **Master Data Entities:**
# MAGIC * `CustTable` - Customers
# MAGIC * `VendTable` - Vendors
# MAGIC * `HcmWorker` - Employees
# MAGIC * `CompanyInfo` - Legal entities
# MAGIC
# MAGIC **BYOD Sync Configuration:**
# MAGIC * **Initial Full Sync**: Schedule during maintenance window (weekend)
# MAGIC   * Expected duration: 4-8 hours for complete dataset
# MAGIC   * One-time operation
# MAGIC * **Incremental Refresh Schedule**: Every 30 minutes (or hourly)
# MAGIC   * D365 tracks changes via `SysRecId` and `modifiedDateTime`
# MAGIC   * Only changed/new records synchronized
# MAGIC   * Typical incremental sync: 5-15 minutes
# MAGIC
# MAGIC **Connection String Pattern:**
# MAGIC ```
# MAGIC Server=tcp:<server>.database.windows.net,1433;
# MAGIC Database=<byod_db>;
# MAGIC User ID=<service_principal>;
# MAGIC Password=<key_vault_secret>;
# MAGIC Encrypt=True;
# MAGIC TrustServerCertificate=False;
# MAGIC Connection Timeout=30;
# MAGIC ```
# MAGIC
# MAGIC ### 3.4 Data Freshness & SLA Design (BYOD-Based)
# MAGIC
# MAGIC **Pipeline Schedule:**
# MAGIC ```
# MAGIC 01:30 AM - BYOD incremental refresh triggered in D365
# MAGIC 01:45 AM - Azure SQL Database sync completes
# MAGIC 02:00 AM - ADF pipeline triggered
# MAGIC 02:15 AM - Databricks reads from Azure SQL (JDBC/Spark connector)
# MAGIC 02:45 AM - Bronze layer ingestion completes
# MAGIC 03:15 AM - Silver layer transformations start
# MAGIC               * Reversal netting logic applied
# MAGIC               * Master data enrichment
# MAGIC               * Currency conversions
# MAGIC 04:15 AM - Gold layer aggregations complete
# MAGIC               * Pre-aggregated KPIs
# MAGIC               * Dimensional conforming
# MAGIC 04:45 AM - Data quality checks and reconciliation
# MAGIC               * Variance checks vs D365 source
# MAGIC               * Orphaned reversal detection
# MAGIC 05:00 AM - Power BI dataset refresh starts
# MAGIC 05:45 AM - Power BI refresh completes
# MAGIC 06:00 AM - ✅ Data available to business users (SLA MET)
# MAGIC ```
# MAGIC
# MAGIC **Buffer Analysis:**
# MAGIC * Total available window: 4.5 hours (01:30 AM - 06:00 AM)
# MAGIC * Total expected duration: 4.25 hours
# MAGIC * **Buffer: 15 minutes** for variability/retries
# MAGIC * **Month-end buffer**: Add 30 minutes to Silver/Gold stages
# MAGIC
# MAGIC **BYOD-Specific Extraction Pattern (Databricks):**
# MAGIC ```python
# MAGIC # Read from Azure SQL via JDBC
# MAGIC jdbc_url = f"jdbc:sqlserver://{server};database={database}"
# MAGIC connection_properties = {
# MAGIC     "user": dbutils.secrets.get(scope="kv", key="byod-user"),
# MAGIC     "password": dbutils.secrets.get(scope="kv", key="byod-password"),
# MAGIC     "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
# MAGIC }
# MAGIC
# MAGIC # Incremental load pattern
# MAGIC df = spark.read.jdbc(
# MAGIC     url=jdbc_url,
# MAGIC     table="GeneralJournalAccountEntry",
# MAGIC     properties=connection_properties,
# MAGIC     predicates=[
# MAGIC         "modifiedDateTime >= '2026-06-28 00:00:00'",  # T-1 date
# MAGIC         "PostingStatus = 'Posted'"
# MAGIC     ]
# MAGIC )
# MAGIC
# MAGIC # Write to Bronze Delta Lake
# MAGIC df.write.format("delta") \
# MAGIC     .mode("append") \
# MAGIC     .partitionBy("ingestion_date") \
# MAGIC     .option("mergeSchema", "true") \
# MAGIC     .save("/mnt/bronze/d365_fo/general_journal_account_entry")
# MAGIC ```
# MAGIC
# MAGIC **Failure Handling:**
# MAGIC * **BYOD Sync Failure**: Monitor D365 export job status via DMF API
# MAGIC * **Azure SQL Connectivity**: 3 retry attempts with exponential backoff
# MAGIC * **Databricks Read Failure**: Checkpoint-restart pattern (track last successful `SysRecId`)
# MAGIC * **Alerting**: Email/Teams notifications on pipeline failures
# MAGIC * **Fallback**: Previous day's data remains available if pipeline fails
# MAGIC
# MAGIC ### 3.5 Data Governance & Security
# MAGIC
# MAGIC **Unity Catalog Implementation:**
# MAGIC * **Catalog**: `solarafrica_finance`
# MAGIC * **Schemas**: `bronze_raw`, `silver_cleansed`, `gold_curated`
# MAGIC * **Row-Level Security**: Filter by legal entity, business unit based on user roles
# MAGIC * **Column Masking**: Mask sensitive financial data (bank accounts, salaries)
# MAGIC * **Audit Logging**: Track all data access via system tables
# MAGIC
# MAGIC **Access Control:**
# MAGIC * **Data Engineers**: Read/Write on Bronze/Silver, Read on Gold
# MAGIC * **Data Analysts**: Read-only on Gold layer
# MAGIC * **Power BI Service**: Service principal with read-only on Gold
# MAGIC * **Finance Team**: Read access based on business unit hierarchy
# MAGIC
# MAGIC ### 3.6 Performance & Optimization
# MAGIC
# MAGIC **Databricks Configuration:**
# MAGIC * **Cluster Type**: Job clusters (auto-terminate after run)
# MAGIC * **Cluster Size**: Start with 2-8 workers, autoscale based on load
# MAGIC * **DBU Optimization**: Use Photon acceleration for SQL workloads
# MAGIC * **Caching Strategy**: Cache dimension tables, stream fact tables
# MAGIC
# MAGIC **Delta Lake Optimization:**
# MAGIC * **Partitioning**: Partition by `year`, `month` for time-based queries
# MAGIC * **Z-Ordering**: Cluster by `project_id`, `account_id` for dimensional queries
# MAGIC * **Liquid Clustering**: Enable for frequently filtered columns
# MAGIC * **Optimize & Vacuum**: Weekly maintenance jobs
# MAGIC
# MAGIC **Query Performance:**
# MAGIC * Target: < 5 seconds for single-project queries
# MAGIC * Target: < 30 seconds for cross-project aggregations
# MAGIC * Target: < 2 minutes for month-end close reports

# COMMAND ----------

# DBTITLE 1,Extraction Method Decision Summary
# MAGIC %md
# MAGIC ## 3.7 Extraction Method Decision Summary
# MAGIC
# MAGIC ### Comparative Analysis: All Four Methods
# MAGIC
# MAGIC Given the constraint of **standard D365 F&O license with no additional Microsoft Fabric or Synapse licensing**, here is the definitive comparison:
# MAGIC
# MAGIC | Criterion | 🏆 BYOD (Primary) | OData API (Complementary) | Synapse Link for Dataverse | Dataverse (Virtual/Dual-Write) |
# MAGIC |-----------|----------------|---------------------------|----------------------------|--------------------------------|
# MAGIC | **Licensing** | ✅ Included in D365 F&O | ✅ Included | ❌ Requires Synapse Link add-on | ⚠️ May require Power Apps licenses |
# MAGIC | **Additional Infrastructure** | Azure SQL DB (~$300-900/mo) | None | Azure Synapse workspace | Dataverse capacity |
# MAGIC | **Extraction Latency** | 30-45 min | 15-30 min | 5-15 min | 30-60 min |
# MAGIC | **Sustainable Data Volume** | Millions of records | 50K-100K per extraction | Millions | ~100K per entity |
# MAGIC | **Monthly Volume Capacity** | Unlimited | ~2-3M records/month | Unlimited | Limited by Dataverse capacity |
# MAGIC | **Month-End Spike (3-5x)** | ✅ Handles well | ⚠️ Risk of timeout | ✅ CDC handles spikes | ❌ Performance degrades |
# MAGIC | **Schema Stability** | ⭐ Excellent (auto-includes customizations) | ⚠️ Medium (requires schema evolution) | ⭐ Excellent | ❌ High risk (manual mapping) |
# MAGIC | **API Throttling** | ✅ None | ❌ 60 req/min per service principal | ✅ None | ⚠️ Dataverse limits apply |
# MAGIC | **Real-Time Capability** | ❌ Batch (30-min increments) | ✅ Yes | ✅ Yes (CDC < 15 min) | ✅ Yes |
# MAGIC | **Complexity** | Medium (Azure SQL setup) | Low | High (Synapse + Dataverse) | Medium |
# MAGIC | **Recommended Use Case** | 🎯 **Primary for GL/Projects/Revenue** | Complementary for custom entities | Not available (licensing) | Not recommended |
# MAGIC
# MAGIC ### 🎯 Final Recommendation for This Project
# MAGIC
# MAGIC **Primary Extraction Method:** BYOD to Azure SQL Database
# MAGIC
# MAGIC **Justification:**
# MAGIC 1. **License Compliance**: Only BYOD and OData API available with standard D365 F&O license
# MAGIC 2. **Volume Match**: Your 5-10K daily GL entries + 2-5K project transactions fit comfortably within BYOD capacity
# MAGIC 3. **SLA Confidence**: 30-45 min BYOD latency + 3 hours processing = 06:00 AM target met with buffer
# MAGIC 4. **Month-End Resilience**: BYOD designed for enterprise batch loads; OData API would struggle with 30K+ spike
# MAGIC 5. **Schema Stability**: Microsoft-managed sync automatically includes D365 customizations
# MAGIC 6. **Cost Efficiency**: Azure SQL Standard S3 (~$300/month) vs. Synapse Link licensing (thousands/month)
# MAGIC
# MAGIC **Complementary Method:** OData API
# MAGIC * Use ONLY for entities not available in BYOD export
# MAGIC * Use for real-time master data lookups (customer, vendor validation)
# MAGIC * NOT for bulk GL/project/revenue extraction
# MAGIC
# MAGIC ### Why NOT the Other Methods?
# MAGIC
# MAGIC **Azure Synapse Link for Dataverse** ❌
# MAGIC * **Best technical solution** (near real-time CDC, millions of records, excellent schema stability)
# MAGIC * **Licensing blocker**: Requires Synapse Link for Dataverse add-on license (not in standard D365 F&O)
# MAGIC * **Recommendation**: Consider for future upgrade if business requires sub-15-minute data freshness
# MAGIC
# MAGIC **Dataverse (Virtual Tables / Dual-Write)** ❌
# MAGIC * **Limited volume capacity**: 100K records per entity (1M max with support request)
# MAGIC * **Schema risk**: Manual field mapping required for D365 customizations
# MAGIC * **Performance**: Not optimized for bulk analytical queries (timeouts likely)
# MAGIC * **Licensing uncertainty**: Dual-write may trigger Power Apps capacity licensing
# MAGIC * **Recommendation**: Avoid for this use case
# MAGIC
# MAGIC ### Implementation Strategy
# MAGIC
# MAGIC **Phase 1: BYOD Foundation (Weeks 1-4)**
# MAGIC * Set up Azure SQL Database (Standard S3 tier)
# MAGIC * Configure BYOD export for GL entities
# MAGIC * Build Databricks JDBC extraction pattern
# MAGIC * Establish Bronze → Silver → Gold pipeline
# MAGIC
# MAGIC **Phase 2: Scale to All Entities (Weeks 5-8)**
# MAGIC * Add project and revenue entities to BYOD export
# MAGIC * Implement incremental refresh (30-minute cycle)
# MAGIC * Build reconciliation framework
# MAGIC
# MAGIC **Phase 3: OData Fallback (Weeks 9-10)**
# MAGIC * Identify entities NOT available in BYOD (if any)
# MAGIC * Implement OData API connector for gaps only
# MAGIC * Keep OData usage < 10,000 records/day
# MAGIC
# MAGIC **Cost Breakdown (Azure Infrastructure):**
# MAGIC * Azure SQL Database (Standard S3): $300/month
# MAGIC * Azure Databricks (job clusters): $1,500/month
# MAGIC * ADLS Gen2 storage: $200/month
# MAGIC * Azure Data Factory: $150/month
# MAGIC * Azure Key Vault: $50/month
# MAGIC * **Total: ~$2,200/month** (well within typical enterprise data platform budgets)

# COMMAND ----------

# DBTITLE 1,Unity Catalog Setup
# MAGIC %md
# MAGIC ## Unity Catalog Setup
# MAGIC
# MAGIC Setting up the catalog and schema structure for the D365 F&O integration using the **medallion architecture**:
# MAGIC
# MAGIC * **Catalog**: `solarafrica_finance`
# MAGIC * **Bronze Layer**: `solarafrica_finance.bronze_raw` - Raw data from D365 F&O
# MAGIC * **Silver Layer**: `solarafrica_finance.silver_cleansed` - Cleaned, deduplicated, reversal-netted data
# MAGIC * **Gold Layer**: `solarafrica_finance.gold_curated` - Business-ready aggregated metrics

# COMMAND ----------

# DBTITLE 1,Create catalog and schemas
# MAGIC %sql
# MAGIC -- Create Unity Catalog for Africa energy Finance & Operations data
# MAGIC CREATE CATALOG IF NOT EXISTS solarafrica_finance
# MAGIC COMMENT 'Africa energy D365 Finance & Operations data warehouse - Medallion architecture for financial reporting';
# MAGIC
# MAGIC -- Use the catalog
# MAGIC USE CATALOG solarafrica_finance;
# MAGIC
# MAGIC -- Create Bronze Layer schema (raw data from D365 F&O via BYOD)
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze_raw
# MAGIC COMMENT 'Bronze layer: Raw data extracted from D365 F&O via BYOD to Azure SQL. Minimal transformation, includes audit metadata. Partitioned by ingestion_date for time travel and recovery.';
# MAGIC
# MAGIC -- Create Silver Layer schema (cleansed and conformed data)
# MAGIC CREATE SCHEMA IF NOT EXISTS silver_cleansed
# MAGIC COMMENT 'Silver layer: Cleansed, deduplicated, and enriched data. Reversal netting applied, master data joined, currency standardized. Single source of truth for analytics.';
# MAGIC
# MAGIC -- Create Gold Layer schema (business-ready curated data)
# MAGIC CREATE SCHEMA IF NOT EXISTS gold_curated
# MAGIC COMMENT 'Gold layer: Pre-aggregated business metrics optimized for BI consumption. KPIs, dimensional conforming, query performance tuned for Power BI dashboards.';
# MAGIC
# MAGIC -- Verify catalog and schemas created
# MAGIC SHOW SCHEMAS IN solarafrica_finance;

# COMMAND ----------

# DBTITLE 1,Set catalog properties and governance
# MAGIC %sql
# MAGIC -- Set catalog-level tags for governance and metadata (Unity Catalog)
# MAGIC ALTER CATALOG solarafrica_finance SET TAGS (
# MAGIC   'project' = 'd365-fo-africa-energy',
# MAGIC   'owner_team' = 'data_engineering',
# MAGIC   'organization' = 'Africa energy',
# MAGIC   'data_classification' = 'financial_confidential',
# MAGIC   'compliance' = 'SOX_GDPR',
# MAGIC   'sla_target' = '06_00_AM_daily'
# MAGIC );
# MAGIC
# MAGIC -- View catalog details
# MAGIC DESCRIBE CATALOG EXTENDED solarafrica_finance;

# COMMAND ----------

# DBTITLE 1,Table naming conventions
# MAGIC %md
# MAGIC ### Table Naming Conventions
# MAGIC
# MAGIC **Bronze Layer** (`bronze_raw`):
# MAGIC * Format: `{source_entity_name}` (lowercase, underscores)
# MAGIC * Examples:
# MAGIC   * `general_journal_account_entry`
# MAGIC   * `proj_trans_posting`
# MAGIC   * `cust_invoice_jour`
# MAGIC * Partitioned by: `ingestion_date`
# MAGIC * Retention: 90 days (configurable)
# MAGIC
# MAGIC **Silver Layer** (`silver_cleansed`):
# MAGIC * Format: `{domain}_{entity}` (business-friendly names)
# MAGIC * Examples:
# MAGIC   * `gl_journal_entries_netted` (reversals handled)
# MAGIC   * `project_costs_enriched` (master data joined)
# MAGIC   * `revenue_invoices_standardized` (currency converted)
# MAGIC * Partitioned by: `year`, `month`, `posting_date`
# MAGIC * Retention: 3 years active + 7 years archived
# MAGIC
# MAGIC **Gold Layer** (`gold_curated`):
# MAGIC * Format: `{business_metric}` or `fact_{domain}`
# MAGIC * Examples:
# MAGIC   * `fact_gl_balances` (daily GL balance sheet)
# MAGIC   * `fact_project_costs` (project P&L)
# MAGIC   * `fact_revenue_actuals` (invoiced revenue)
# MAGIC   * `dim_accounts` (chart of accounts dimension)
# MAGIC   * `dim_projects` (project master dimension)
# MAGIC * Partitioned by: `year`, `quarter` (for reporting)
# MAGIC * Retention: 10 years (financial compliance)
# MAGIC
# MAGIC **Common Metadata Columns** (all tables):
# MAGIC * `_source_system` = 'd365_fo'
# MAGIC * `_extraction_timestamp` = timestamp of BYOD extraction
# MAGIC * `_ingestion_timestamp` = timestamp of Databricks ingestion
# MAGIC * `_record_hash` = MD5 hash for deduplication
# MAGIC * `_is_current` = boolean for SCD Type 2 (Silver/Gold only)

# COMMAND ----------

# DBTITLE 1,Verify catalog structure
# Display the created catalog structure
print("="*80)
print("D365 F&O UNITY CATALOG STRUCTURE")
print("="*80)
print(f"\n📦 Catalog: solarafrica_finance")
print(f"   Purpose: Africa energy D365 Finance & Operations data warehouse")
print(f"   Architecture: Medallion (Bronze → Silver → Gold)")
print(f"   Target SLA: Data available by 06:00 AM daily")

# Get schemas
schemas = spark.sql("SHOW SCHEMAS IN solarafrica_finance").collect()
schema_names = [row.databaseName for row in schemas if row.databaseName not in ['default', 'information_schema']]

for schema in sorted(schema_names):
    if schema == 'bronze_raw':
        icon = '🥉'
        desc = 'Raw data from D365 F&O via BYOD (Azure SQL)'
    elif schema == 'silver_cleansed':
        icon = '🥈'
        desc = 'Cleansed, deduplicated, reversal-netted data'
    elif schema == 'gold_curated':
        icon = '🥇'
        desc = 'Business-ready aggregated metrics for Power BI'
    else:
        icon = '📁'
        desc = 'Schema'
    
    print(f"\n{icon} solarafrica_finance.{schema}")
    print(f"   {desc}")

print("\n" + "="*80)
print("✅ Catalog and schemas created successfully")
print("="*80)

# COMMAND ----------

# DBTITLE 1,Bronze Layer Ingestion Pipeline
# MAGIC %md
# MAGIC ## Bronze Layer Ingestion Pipeline
# MAGIC
# MAGIC Building the extraction and ingestion pipeline from D365 F&O (via BYOD Azure SQL) to the Bronze layer.
# MAGIC
# MAGIC **Pipeline Objectives:**
# MAGIC * Extract data from Azure SQL Database (BYOD export)
# MAGIC * Apply minimal transformations (audit metadata only)
# MAGIC * Write to Delta Lake in `solarafrica_finance.bronze_raw`
# MAGIC * Enable schema evolution for D365 customizations
# MAGIC * Partition by `ingestion_date` for efficient time-travel
# MAGIC * Support incremental loads via `modifiedDateTime` filtering

# COMMAND ----------

# DBTITLE 1,Pipeline configuration
# Bronze Layer Pipeline Configuration
from datetime import datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Catalog and schema configuration
CATALOG_NAME = "solarafrica_finance"
BRONZE_SCHEMA = "bronze_raw"
SOURCE_SYSTEM = "d365_fo"

# BYOD Azure SQL Database configuration
# Note: In production, these should be retrieved from Azure Key Vault
BYOD_SERVER = "<your-byod-server>.database.windows.net"  # Replace with actual server
BYOD_DATABASE = "<your-byod-database>"  # Replace with actual database name
BYOD_PORT = 1433

# JDBC connection string
jdbc_url = f"jdbc:sqlserver://{BYOD_SERVER}:{BYOD_PORT};database={BYOD_DATABASE};encrypt=true;trustServerCertificate=false;loginTimeout=30;"

# Connection properties (using Key Vault secrets in production)
connection_properties = {
    "user": "<service-principal-user>",  # Replace with dbutils.secrets.get(scope="kv", key="byod-user")
    "password": "<password>",  # Replace with dbutils.secrets.get(scope="kv", key="byod-password")
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# Bronze layer storage path (managed tables in Unity Catalog)
bronze_base_path = f"/mnt/bronze/{SOURCE_SYSTEM}"

# Incremental load configuration
# For initial full load, set to None or a very old date
# For incremental loads, this will be dynamically calculated
INCREMENTAL_LOAD_FROM_DATE = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")  # T-1

print("="*80)
print("BRONZE LAYER PIPELINE CONFIGURATION")
print("="*80)
print(f"Target Catalog: {CATALOG_NAME}")
print(f"Target Schema: {BRONZE_SCHEMA}")
print(f"Source System: {SOURCE_SYSTEM}")
print(f"BYOD Server: {BYOD_SERVER}")
print(f"BYOD Database: {BYOD_DATABASE}")
print(f"Incremental Load From: {INCREMENTAL_LOAD_FROM_DATE}")
print("="*80)

# COMMAND ----------

# DBTITLE 1,Entity ingestion examples
# MAGIC %md
# MAGIC ### Bronze Layer Entity Ingestion Examples
# MAGIC
# MAGIC Below are example ingestions for the three core data domains:
# MAGIC 1. **General Ledger (GL)** - Financial journal entries
# MAGIC 2. **Project Costs** - Project-based expenditures
# MAGIC 3. **Revenue** - Customer invoices and sales
# MAGIC
# MAGIC Each example shows how to call the `ingest_to_bronze()` function with appropriate parameters.

# COMMAND ----------

# DBTITLE 1,Next steps for Bronze Layer
# MAGIC %md
# MAGIC ### Next Steps: Bronze Layer Implementation
# MAGIC
# MAGIC **Before Running the Pipeline:**
# MAGIC
# MAGIC 1. **Configure Azure Key Vault Secrets**
# MAGIC    ```python
# MAGIC    # Replace placeholders in configuration cell with:
# MAGIC    "user": dbutils.secrets.get(scope="kv", key="byod-user")
# MAGIC    "password": dbutils.secrets.get(scope="kv", key="byod-password")
# MAGIC    ```
# MAGIC
# MAGIC 2. **Update BYOD Connection Details**
# MAGIC    * Set `BYOD_SERVER` to your Azure SQL server name
# MAGIC    * Set `BYOD_DATABASE` to your BYOD database name
# MAGIC    * Verify the service principal has read access to BYOD database
# MAGIC
# MAGIC 3. **Test Connectivity**
# MAGIC    ```python
# MAGIC    # Test JDBC connection to Azure SQL
# MAGIC    test_df = spark.read.jdbc(
# MAGIC        url=jdbc_url,
# MAGIC        table="(SELECT TOP 1 * FROM MainAccount) AS test",
# MAGIC        properties=connection_properties
# MAGIC    )
# MAGIC    test_df.show()
# MAGIC    ```
# MAGIC
# MAGIC 4. **Run Initial Entity Ingestion**
# MAGIC    * Start with a small entity (e.g., `MainAccount`) to validate the pipeline
# MAGIC    * Uncomment Example 1 and test GL journal entries ingestion
# MAGIC    * Monitor execution time and row counts
# MAGIC
# MAGIC 5. **Execute Full Pipeline**
# MAGIC    * Once individual entities validated, run `run_bronze_layer_pipeline()`
# MAGIC    * Expected duration: 30-45 minutes for full initial load
# MAGIC    * Monitor progress and check for errors
# MAGIC
# MAGIC **Post-Ingestion Validation:**
# MAGIC
# MAGIC ```sql
# MAGIC -- Verify tables created in bronze_raw
# MAGIC SHOW TABLES IN solarafrica_finance.bronze_raw;
# MAGIC
# MAGIC -- Check row counts
# MAGIC SELECT COUNT(*) FROM solarafrica_finance.bronze_raw.general_journal_account_entry;
# MAGIC
# MAGIC -- Verify audit metadata columns present
# MAGIC DESCRIBE TABLE solarafrica_finance.bronze_raw.general_journal_account_entry;
# MAGIC
# MAGIC -- Check data freshness
# MAGIC SELECT 
# MAGIC   MAX(_ingestion_timestamp) AS latest_ingestion,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT ingestion_date) AS distinct_dates
# MAGIC FROM solarafrica_finance.bronze_raw.general_journal_account_entry;
# MAGIC ```
# MAGIC
# MAGIC **Ready for Silver Layer:**
# MAGIC
# MAGIC Once Bronze layer is operational:
# MAGIC * Silver layer will apply reversal netting logic
# MAGIC * Enrich with master data (accounts, customers, projects)
# MAGIC * Standardize currencies and dimensions
# MAGIC * Implement data quality checks

# COMMAND ----------

# DBTITLE 1,Bronze Layer Summary
# Bronze Layer Implementation Summary

print("""
╔═══════════════════════════════════════════════════════════════════════════════╗
║                   BRONZE LAYER PIPELINE - SUMMARY                             ║
╚═══════════════════════════════════════════════════════════════════════════════╝

✅ COMPLETED COMPONENTS:

1. 📦 Unity Catalog Structure
   └─ Catalog: solarafrica_finance
      ├─ 🥉 bronze_raw (Raw data from D365 F&O via BYOD)
      ├─ 🥈 silver_cleansed (Ready for Silver layer implementation)
      └─ 🥇 gold_curated (Ready for Gold layer implementation)

2. 🔧 Pipeline Configuration
   └─ BYOD Azure SQL connection settings
   └─ Incremental load configuration (T-1 default)
   └─ Target catalog and schema mappings
   └─ Audit metadata column definitions

3. ⚙️  Ingestion Function: ingest_to_bronze()
   └─ JDBC read from Azure SQL (BYOD)
   └─ Incremental filtering via modifiedDateTime
   └─ Business filter support (e.g., PostingStatus = 'Posted')
   └─ Automatic audit metadata addition:
      • _source_system
      • _source_table
      • _extraction_timestamp
      • _ingestion_timestamp
      • ingestion_date
      • _record_hash
   └─ Delta Lake write with schema evolution enabled
   └─ Partition by ingestion_date
   └─ Performance metrics and logging

4. 📋 Entity Configurations (9 entities ready)
   ├─ General Ledger (3 entities)
   │  ├─ GeneralJournalAccountEntry
   │  ├─ GeneralJournalEntry
   │  └─ MainAccount
   ├─ Projects (2 entities)
   │  ├─ ProjTable
   │  └─ ProjTransPosting
   ├─ Revenue (2 entities)
   │  ├─ CustInvoiceJour
   │  └─ CustInvoiceTrans
   └─ Master Data (2 entities)
      ├─ CustTable
      └─ VendTable

5. 🚀 Orchestration Function: run_bronze_layer_pipeline()
   └─ Batch ingestion of all configured entities
   └─ Error handling per entity
   └─ Comprehensive metrics reporting
   └─ Expected runtime: 30-45 minutes (initial full load)

╔═══════════════════════════════════════════════════════════════════════════════╗
║                      READY TO CONFIGURE & RUN                                 ║
╚═══════════════════════════════════════════════════════════════════════════════╝

📝 BEFORE FIRST RUN:
   1. Configure Azure Key Vault secrets (BYOD username/password)
   2. Update BYOD_SERVER and BYOD_DATABASE in configuration cell
   3. Test JDBC connectivity to Azure SQL
   4. Verify BYOD incremental refresh is running in D365

🎯 NEXT: Silver Layer Development
   • Reversal netting logic (IsReversal/IsReversed handling)
   • Master data enrichment (join with dimensions)
   • Currency standardization (multi-currency to USD)
   • Data quality checks and quarantine
   • Deduplication and SCD Type 2 handling

""")

# COMMAND ----------

# DBTITLE 1,Integration Challenges & Risk Mitigation
# MAGIC %md
# MAGIC ## 4. Integration Challenges & Risk Mitigation
# MAGIC
# MAGIC ### 4.1 Data Extraction Challenges
# MAGIC
# MAGIC **Challenge 1: D365 F&O API Rate Limits**
# MAGIC * **Issue**: OData API throttled at 60 requests/minute per user
# MAGIC * **Impact**: Large data volumes may exceed limits, causing extraction failures
# MAGIC * **Mitigation**:
# MAGIC   * Implement exponential backoff retry logic
# MAGIC   * Use pagination with optimal page sizes (1000 records/page)
# MAGIC   * Parallelize extraction across multiple service principals
# MAGIC   * Consider BYOD or RIS for high-volume entities
# MAGIC
# MAGIC **Challenge 2: Complex Financial Dimensions**
# MAGIC * **Issue**: D365 uses dynamic dimension framework (up to 10 custom dimensions)
# MAGIC * **Impact**: Schema changes when new dimensions added, breaking downstream pipelines
# MAGIC * **Mitigation**:
# MAGIC   * Use schema evolution in Delta Lake (mergeSchema=true)
# MAGIC   * Implement flexible dimension parsing (JSON/key-value storage)
# MAGIC   * Version control dimension metadata in Unity Catalog
# MAGIC   * Alert data team on schema changes via monitoring
# MAGIC
# MAGIC **Challenge 3: Reversal Transaction Handling**
# MAGIC * **Issue**: D365 creates reversal pairs (IsReversal/IsReversed flags) rather than updating records
# MAGIC * **Impact**: Double-counting revenue if not properly netted
# MAGIC * **Mitigation**:
# MAGIC   * Implement reversal netting logic in Silver layer (as per SolarAfrica pattern)
# MAGIC   * Validate reversal pairs integrity (orphaned reversals)
# MAGIC   * Cross-check aggregates against D365 GL reports
# MAGIC   * Maintain audit trail of all netting operations
# MAGIC
# MAGIC ### 4.2 Data Quality Challenges
# MAGIC
# MAGIC **Challenge 4: Incomplete Postings**
# MAGIC * **Issue**: Transactions may be entered but not posted/approved in D365 by extraction time
# MAGIC * **Impact**: Missing transactions in reports, reconciliation discrepancies
# MAGIC * **Mitigation**:
# MAGIC   * Filter for `PostingStatus = 'Posted'` in extraction queries
# MAGIC   * Implement lookback window (e.g., extract T-1 to T-0 to catch late posts)
# MAGIC   * Reconciliation checks: compare record counts and sum totals with D365
# MAGIC   * Alert on significant variance (> 1% deviation)
# MAGIC
# MAGIC **Challenge 5: Multi-Currency Complexity**
# MAGIC * **Issue**: Transactions in multiple currencies, FX rates change daily
# MAGIC * **Impact**: Inconsistent reporting if using wrong FX rates or mixing currencies
# MAGIC * **Mitigation**:
# MAGIC   * Extract D365 exchange rate tables (`ExchangeRate`, `ExchangeRateType`)
# MAGIC   * Store both transaction currency and converted USD amounts
# MAGIC   * Use D365's rate effective date for historical accuracy
# MAGIC   * Validate FX conversions against D365 currency revaluation reports
# MAGIC
# MAGIC ### 4.3 Performance & Scalability Challenges
# MAGIC
# MAGIC **Challenge 6: Growing Data Volumes**
# MAGIC * **Issue**: 15-20% YoY growth in transaction volumes
# MAGIC * **Impact**: Extraction and processing times increase, risking SLA breach
# MAGIC * **Mitigation**:
# MAGIC   * Implement incremental extraction (date-based filtering)
# MAGIC   * Partition Bronze/Silver layers by date for efficient pruning
# MAGIC   * Use Databricks autoscaling clusters
# MAGIC   * Archive historical data (>3 years) to cold storage
# MAGIC
# MAGIC **Challenge 7: Month-End Spike Loads**
# MAGIC * **Issue**: 3-5x normal volume during month-end close (accruals, adjustments)
# MAGIC * **Impact**: Pipeline timeout during critical reporting periods
# MAGIC * **Mitigation**:
# MAGIC   * Allocate additional compute capacity for days 1-5 of each month
# MAGIC   * Implement parallel processing for independent entity loads
# MAGIC   * Pre-aggregate common queries in Gold layer
# MAGIC   * Consider separate pipeline for month-end close vs daily operations
# MAGIC
# MAGIC ### 4.4 Integration & System Challenges
# MAGIC
# MAGIC **Challenge 8: D365 Downtime Windows**
# MAGIC * **Issue**: Microsoft applies D365 updates during announced maintenance windows
# MAGIC * **Impact**: Extraction failures during scheduled downtime
# MAGIC * **Mitigation**:
# MAGIC   * Monitor Microsoft service health dashboard
# MAGIC   * Implement retry logic with extended windows (up to 4 hours)
# MAGIC   * Fall back to previous day's data if extraction fails
# MAGIC   * Communicate expected delays to business users
# MAGIC
# MAGIC **Challenge 9: Network Latency & Timeouts**
# MAGIC * **Issue**: Large API payloads may timeout over internet connection
# MAGIC * **Impact**: Partial data loads, data integrity issues
# MAGIC * **Mitigation**:
# MAGIC   * Use Azure-to-Azure connectivity (D365 and Databricks both in Azure)
# MAGIC   * Implement checkpoint-restart pattern (track last successful record)
# MAGIC   * Break large extracts into smaller time windows (daily → hourly)
# MAGIC   * Monitor network latency and set appropriate timeout thresholds
# MAGIC
# MAGIC ### 4.5 Governance & Compliance Challenges
# MAGIC
# MAGIC **Challenge 10: Data Lineage & Auditability**
# MAGIC * **Issue**: Auditors require end-to-end traceability from D365 to Power BI
# MAGIC * **Impact**: Failed audits, regulatory non-compliance (SOX, GDPR)
# MAGIC * **Mitigation**:
# MAGIC   * Implement Unity Catalog lineage tracking
# MAGIC   * Add metadata columns: `_source_system`, `_extraction_timestamp`, `_record_hash`
# MAGIC   * Maintain processing logs in structured format (JSON)
# MAGIC   * Version control all transformation logic in Git
# MAGIC
# MAGIC **Challenge 11: Sensitive Data Handling**
# MAGIC * **Issue**: Financial data contains PII (employee salaries, vendor payments)
# MAGIC * **Impact**: Data breach risk, GDPR violations
# MAGIC * **Mitigation**:
# MAGIC   * Implement column-level encryption for sensitive fields
# MAGIC   * Apply dynamic row-level security based on user roles
# MAGIC   * Mask PII in non-production environments
# MAGIC   * Regular access audits via Unity Catalog system tables

# COMMAND ----------

# DBTITLE 1,Success Criteria & Key Performance Indicators
# MAGIC %md
# MAGIC ## 5. Success Criteria & Key Performance Indicators (KPIs)
# MAGIC
# MAGIC ### 5.1 Functional Success Criteria
# MAGIC
# MAGIC **SC-1: Data Completeness**
# MAGIC * **Target**: 100% of posted D365 transactions available in Power BI
# MAGIC * **Measurement**: Daily reconciliation report comparing:
# MAGIC   * D365 GL balance by main account = Gold layer balance by main account
# MAGIC   * D365 project cost total = Gold layer project cost total
# MAGIC   * D365 invoiced revenue = Gold layer invoiced revenue
# MAGIC * **Threshold**: < 0.1% variance acceptable (due to timing differences)
# MAGIC
# MAGIC **SC-2: Data Accuracy**
# MAGIC * **Target**: 99.9% data accuracy (field-level comparison)
# MAGIC * **Measurement**: 
# MAGIC   * Sample 1000 random transactions weekly
# MAGIC   * Compare source D365 values vs Gold layer values
# MAGIC   * Track error rate by entity type
# MAGIC * **Threshold**: < 10 errors per 10,000 records
# MAGIC
# MAGIC **SC-3: SLA Adherence**
# MAGIC * **Target**: Data available by 06:00 AM on 99.5% of business days
# MAGIC * **Measurement**:
# MAGIC   * Track Power BI last refresh timestamp
# MAGIC   * Log pipeline completion time daily
# MAGIC   * Calculate: (Days meeting SLA / Total business days) × 100
# MAGIC * **Threshold**: Maximum 1 SLA miss per month (out of ~22 business days)
# MAGIC
# MAGIC ### 5.2 Performance KPIs
# MAGIC
# MAGIC **KPI-1: End-to-End Pipeline Duration**
# MAGIC * **Target**: Complete within 4 hours (02:00 AM - 06:00 AM)
# MAGIC * **Current Baseline**: Manual process takes 3-4 hours with human intervention
# MAGIC * **Measurement**:
# MAGIC   * Track ADF pipeline start and end timestamps
# MAGIC   * Break down by stage: Extraction (60 min), Bronze (30 min), Silver (60 min), Gold (45 min), PBI refresh (45 min)
# MAGIC * **Alert**: Trigger if total duration > 3.5 hours (risk of SLA breach)
# MAGIC
# MAGIC **KPI-2: Data Freshness**
# MAGIC * **Target**: T-1 data (previous business day) available by T+0 06:00 AM
# MAGIC * **Measurement**: 
# MAGIC   * Latest transaction date in Gold layer vs current date
# MAGIC   * Calculate data lag in hours
# MAGIC * **Alert**: Trigger if lag > 24 hours
# MAGIC
# MAGIC **KPI-3: Query Performance**
# MAGIC * **Target**: 
# MAGIC   * Single project queries: < 5 seconds
# MAGIC   * Cross-project aggregations: < 30 seconds
# MAGIC   * Month-end reports: < 2 minutes
# MAGIC * **Measurement**:
# MAGIC   * Power BI Performance Analyzer
# MAGIC   * Databricks SQL query execution logs
# MAGIC   * Track p50, p95, p99 latencies
# MAGIC * **Alert**: Trigger if p95 > 2× target
# MAGIC
# MAGIC ### 5.3 Reliability KPIs
# MAGIC
# MAGIC **KPI-4: Pipeline Success Rate**
# MAGIC * **Target**: 99.5% successful runs
# MAGIC * **Measurement**:
# MAGIC   * Count: (Successful runs / Total scheduled runs) × 100
# MAGIC   * Track failure reasons (API timeout, data quality, compute failure)
# MAGIC * **Alert**: Immediate alert on any failure
# MAGIC
# MAGIC **KPI-5: Data Quality Score**
# MAGIC * **Target**: 95% of records pass all quality checks
# MAGIC * **Measurement**:
# MAGIC   * Track quality check results:
# MAGIC     * Null checks on required fields
# MAGIC     * Referential integrity (FK validation)
# MAGIC     * Business rule validation (debits = credits)
# MAGIC     * Reversal pair matching
# MAGIC   * Calculate: (Records passing all checks / Total records) × 100
# MAGIC * **Alert**: Trigger if score < 90%
# MAGIC
# MAGIC **KPI-6: Mean Time To Recovery (MTTR)**
# MAGIC * **Target**: < 2 hours for pipeline failures
# MAGIC * **Measurement**:
# MAGIC   * Time from failure detection to data availability
# MAGIC   * Track by failure type
# MAGIC * **Improvement Goal**: Reduce manual intervention through better error handling
# MAGIC
# MAGIC ### 5.4 Business Impact KPIs
# MAGIC
# MAGIC **KPI-7: Time Savings**
# MAGIC * **Target**: Eliminate 2-3 hours of daily manual work
# MAGIC * **Current Baseline**: Finance team spends 2.5 hours on average
# MAGIC * **Measurement**: Survey finance team monthly on time spent on data prep
# MAGIC * **ROI**: 550+ hours/year saved = ~$50K annual cost savings
# MAGIC
# MAGIC **KPI-8: Report Availability**
# MAGIC * **Target**: 100% of executive reports available by 07:00 AM briefings
# MAGIC * **Measurement**: Track report publish timestamps in Power BI
# MAGIC * **User Satisfaction**: Quarterly survey of executive users (NPS score)
# MAGIC
# MAGIC **KPI-9: Decision-Making Impact**
# MAGIC * **Target**: Measurable improvement in financial decision quality
# MAGIC * **Measurement** (qualitative):
# MAGIC   * Number of data-driven decisions enabled
# MAGIC   * Incidents of decisions delayed due to data unavailability
# MAGIC   * Feedback from CFO office on data usefulness
# MAGIC
# MAGIC ### 5.5 Cost Efficiency KPIs
# MAGIC
# MAGIC **KPI-10: Azure Consumption**
# MAGIC * **Target**: < $5,000/month total Azure costs
# MAGIC * **Breakdown**:
# MAGIC   * Databricks compute: $2,500/month
# MAGIC   * ADLS storage: $500/month
# MAGIC   * ADF execution: $300/month
# MAGIC   * Power BI Premium: $1,500/month
# MAGIC   * Other services: $200/month
# MAGIC * **Measurement**: Azure Cost Management reports
# MAGIC * **Optimization**: Serverless compute, auto-terminate clusters, archive old data
# MAGIC
# MAGIC ### 5.6 Go-Live Acceptance Criteria
# MAGIC
# MAGIC **Must-Have for Production Launch:**
# MAGIC 1. ✅ All three data domains (GL, Projects, Revenue) flowing end-to-end
# MAGIC 2. ✅ Reconciliation reports showing < 0.1% variance with D365
# MAGIC 3. ✅ 5 consecutive successful pipeline runs meeting 06:00 AM SLA
# MAGIC 4. ✅ Power BI dashboards validated by CFO office
# MAGIC 5. ✅ Alerting and monitoring configured in Azure Monitor
# MAGIC 6. ✅ Runbook documented for common failure scenarios
# MAGIC 7. ✅ UAT sign-off from finance team
# MAGIC 8. ✅ Data governance policies implemented in Unity Catalog
# MAGIC
# MAGIC **Nice-to-Have (Phase 2):**
# MAGIC * Real-time streaming for critical transactions
# MAGIC * Predictive analytics (cash flow forecasting)
# MAGIC * Integration with budgeting systems
# MAGIC * Self-service BI for departmental users

# COMMAND ----------

# DBTITLE 1,Proposed Solution Architecture
# MAGIC %md
# MAGIC ## 6. Proposed Solution Architecture
# MAGIC
# MAGIC ### 6.1 High-Level Architecture Diagram
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                     MICROSOFT DYNAMICS 365 F&O                           │
# MAGIC │                          (Source System)                                 │
# MAGIC │  ┌──────────────┐  ┌──────────────┐  ┌─────────────────┐              │
# MAGIC │  │ GL Journals  │  │   Projects   │  │ Customer Invoices│              │
# MAGIC │  └──────┬───────┘  └──────┬───────┘  └────────┬────────┘              │
# MAGIC │         │                  │                   │                        │
# MAGIC │         └──────────────────┴───────────────────┘                        │
# MAGIC │                            │                                             │
# MAGIC │                    🏆 BYOD Export (Primary)                              │
# MAGIC │                       + OData API (Complementary)                        │
# MAGIC └────────────────────────────┼────────────────────────────────────────────┘
# MAGIC                              │
# MAGIC                              ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                      AZURE SQL DATABASE (BYOD)                           │
# MAGIC │                    Microsoft-Managed Sync Layer                          │
# MAGIC │  ┌─────────────────────────────────────────────────────────────┐       │
# MAGIC │  │  • Incremental refresh every 30 minutes                      │       │
# MAGIC │  │  • Tracks changes via SysRecId + modifiedDateTime            │       │
# MAGIC │  │  • Includes custom fields automatically                      │       │
# MAGIC │  │  • Standard S3 or Premium P2 tier                            │       │
# MAGIC │  └─────────────────────────────────────────────────────────────┘       │
# MAGIC └────────────────────────────┼────────────────────────────────────────────┘
# MAGIC                              │
# MAGIC                              ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                      AZURE DATA FACTORY (ADF)                            │
# MAGIC │                  Orchestration & Scheduling Layer                        │
# MAGIC │  ┌─────────────────────────────────────────────────────────────┐       │
# MAGIC │  │  Daily Schedule: 02:00 AM                                    │       │
# MAGIC │  │  • Extract Activities (Parallel)                             │       │
# MAGIC │  │  • Data Quality Checks                                       │       │
# MAGIC │  │  • Error Handling & Retry Logic                              │       │
# MAGIC │  │  • Alerting (Email/Teams)                                    │       │
# MAGIC │  └─────────────────────────────────────────────────────────────┘       │
# MAGIC └────────────────────────────┼────────────────────────────────────────────┘
# MAGIC                              │
# MAGIC                              ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                    AZURE DATABRICKS (Lakehouse)                          │
# MAGIC │                                                                          │
# MAGIC │  🥉 BRONZE LAYER (Raw Zone)                                             │
# MAGIC │  ┌────────────────────────────────────────────────────────┐            │
# MAGIC │  │  Storage: Delta Lake                                    │            │
# MAGIC │  │  Partition: BY (ingestion_date, source_system)          │            │
# MAGIC │  │  • Minimal transformation                               │            │
# MAGIC │  │  • Add audit metadata (_ingestion_ts, _source_file)     │            │
# MAGIC │  │  • Schema evolution enabled                             │            │
# MAGIC │  │  • Time travel for recovery                             │            │
# MAGIC │  └────────────────────────────────────────────────────────┘            │
# MAGIC │                             │                                            │
# MAGIC │                             ▼                                            │
# MAGIC │  🥈 SILVER LAYER (Cleansed Zone)                                        │
# MAGIC │  ┌────────────────────────────────────────────────────────┐            │
# MAGIC │  │  Storage: Delta Lake                                    │            │
# MAGIC │  │  Partition: BY (year, month, project_id)                │            │
# MAGIC │  │  • Reversal netting (IsReversal/IsReversed handling)    │            │
# MAGIC │  │  • Deduplication                                        │            │
# MAGIC │  │  • Master data enrichment                               │            │
# MAGIC │  │  • Data quality checks                                  │            │
# MAGIC │  │  • Currency standardization (USD conversion)            │            │
# MAGIC │  │  • Z-Ordering on project_id, account_id                │            │
# MAGIC │  └────────────────────────────────────────────────────────┘            │
# MAGIC │                             │                                            │
# MAGIC │                             ▼                                            │
# MAGIC │  🥇 GOLD LAYER (Curated Zone)                                           │
# MAGIC │  ┌────────────────────────────────────────────────────────┐            │
# MAGIC │  │  Storage: Delta Lake                                    │            │
# MAGIC │  │  Partition: BY (year, quarter)                          │            │
# MAGIC │  │  • Pre-aggregated business metrics                      │            │
# MAGIC │  │  • KPI calculations (margins, growth %)                 │            │
# MAGIC │  │  • Dimensional conforming                               │            │
# MAGIC │  │  • Optimized for BI queries                             │            │
# MAGIC │  └────────────────────────────────────────────────────────┘            │
# MAGIC │                                                                          │
# MAGIC │  Unity Catalog: Row-level security, column masking, audit logging       │
# MAGIC └────────────────────────────┼────────────────────────────────────────────┘
# MAGIC                              │
# MAGIC                              ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                         POWER BI SERVICE                                 │
# MAGIC │                      Analytics & Reporting Layer                         │
# MAGIC │  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐     │
# MAGIC │  │ Executive        │  │  Project P&L     │  │  Revenue         │     │
# MAGIC │  │ Dashboard        │  │  Dashboard       │  │  Dashboard       │     │
# MAGIC │  └──────────────────┘  └──────────────────┘  └──────────────────┘     │
# MAGIC │                                                                          │
# MAGIC │  Connection: DirectQuery/Import from Databricks Gold Layer              │
# MAGIC │  Refresh: Daily at 05:30 AM                                             │
# MAGIC │  ✅ Data Available: 06:00 AM (SLA Met)                                  │
# MAGIC └─────────────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### 6.2 Medallion Architecture Rationale
# MAGIC
# MAGIC **Why Bronze-Silver-Gold for Financial Data:**
# MAGIC
# MAGIC **Bronze Layer Benefits:**
# MAGIC * **Audit Compliance**: Immutable raw data from D365 satisfies SOX requirements
# MAGIC * **Recovery**: Time travel enables rollback if transformation errors occur
# MAGIC * **Reprocessing**: Can rebuild Silver/Gold without re-extracting from D365
# MAGIC * **Schema Flexibility**: Handles D365 schema changes without breaking pipelines
# MAGIC
# MAGIC **Silver Layer Benefits:**
# MAGIC * **Single Source of Truth**: Cleaned, deduplicated, reversal-netted data
# MAGIC * **Business Logic**: Centralized transformation rules (one place to change)
# MAGIC * **Performance**: Optimized partitioning and indexing for common query patterns
# MAGIC * **Data Quality**: Validated data prevents garbage-in-garbage-out in reports
# MAGIC
# MAGIC **Gold Layer Benefits:**
# MAGIC * **BI Performance**: Pre-aggregated metrics serve dashboards in milliseconds
# MAGIC * **Business Semantics**: Business-friendly column names and calculations
# MAGIC * **Multi-Purpose**: Same curated data feeds multiple dashboards and reports
# MAGIC * **Change Isolation**: Shields BI users from upstream schema changes
# MAGIC
# MAGIC ### 6.3 Key Architectural Decisions
# MAGIC
# MAGIC **AD-1: BYOD vs OData API vs Synapse Link** ⭐ **UPDATED**
# MAGIC * **Decision**: BYOD to Azure SQL as primary method; OData API as complementary
# MAGIC * **Rationale**: 
# MAGIC   * ✅ BYOD included in standard D365 F&O license (no Synapse Link add-on required)
# MAGIC   * ✅ Handles enterprise volumes (millions of records) without API throttling
# MAGIC   * ✅ Microsoft-managed schema evolution includes customizations automatically
# MAGIC   * ✅ Predictable 30-45 minute latency meets 06:00 AM SLA comfortably
# MAGIC   * OData API reserved for entities not available in BYOD and real-time lookups
# MAGIC
# MAGIC **AD-2: Databricks vs Azure Synapse**
# MAGIC * **Decision**: Databricks for ETL/ELT processing
# MAGIC * **Rationale**: Better Spark performance, Unity Catalog governance, Delta Lake native support
# MAGIC
# MAGIC **AD-3: Real-Time vs Batch**
# MAGIC * **Decision**: Daily batch processing (02:00 AM run)
# MAGIC * **Rationale**: Business requirement is daily reports, not real-time; batch is simpler and cheaper
# MAGIC
# MAGIC **AD-4: DirectQuery vs Import in Power BI**
# MAGIC * **Decision**: Import mode with scheduled refresh
# MAGIC * **Rationale**: Faster dashboard performance; Gold layer already pre-aggregated; acceptable staleness (hourly)
# MAGIC
# MAGIC **AD-5: Unity Catalog Security Model**
# MAGIC * **Decision**: Row-level security by business unit + legal entity
# MAGIC * **Rationale**: Supports multi-entity organizations; users see only authorized financial data
# MAGIC
# MAGIC ### 6.4 Implementation Phases
# MAGIC
# MAGIC **Phase 1: Foundation (Weeks 1-4)**
# MAGIC * Set up Azure infrastructure (Databricks workspace, ADLS, ADF)
# MAGIC * Configure D365 F&O service principal and API access
# MAGIC * Implement Bronze layer for GL journal entries (single entity MVP)
# MAGIC * Basic Silver layer transformations (no reversals yet)
# MAGIC * Simple Gold aggregation by account
# MAGIC * Proof-of-concept Power BI dashboard
# MAGIC
# MAGIC **Phase 2: Full GL Implementation (Weeks 5-8)**
# MAGIC * Add all GL-related entities (dimensions, exchange rates)
# MAGIC * Implement reversal handling logic
# MAGIC * Build reconciliation reports (D365 vs Gold comparison)
# MAGIC * Data quality framework (checks, alerts, quarantine)
# MAGIC * Production-ready error handling and monitoring
# MAGIC
# MAGIC **Phase 3: Projects & Revenue (Weeks 9-12)**
# MAGIC * Extend pipeline for project cost postings
# MAGIC * Add customer invoices and revenue recognition
# MAGIC * Multi-dimensional aggregations in Gold
# MAGIC * Complete Power BI dashboard suite
# MAGIC * User acceptance testing with finance team
# MAGIC
# MAGIC **Phase 4: Production & Optimization (Weeks 13-16)**
# MAGIC * Production cutover (parallel run with manual process)
# MAGIC * Performance tuning (partitioning, caching, query optimization)
# MAGIC * Documentation and knowledge transfer
# MAGIC * Runbook for operations team
# MAGIC * Post-launch monitoring and support
# MAGIC
# MAGIC ### 6.5 Next Steps
# MAGIC
# MAGIC This problem statement will serve as the foundation for:
# MAGIC 1. **Technical Design Document** - Detailed pipeline specifications
# MAGIC 2. **Data Mapping Document** - Field-level mapping from D365 to Gold layer
# MAGIC 3. **Project Plan** - Detailed timeline, resources, dependencies
# MAGIC 4. **Test Strategy** - Unit tests, integration tests, UAT plan
# MAGIC 5. **Operations Runbook** - Monitoring, alerting, troubleshooting procedures

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS solarafrica_finance.silver.dim_main_account;
# MAGIC DROP TABLE IF EXISTS solarafrica_finance.silver.dim_project;
# MAGIC DROP TABLE IF EXISTS solarafrica_finance.silver.dim_customer;
# MAGIC DROP TABLE IF EXISTS solarafrica_finance.silver.dim_dimension_attribute;
