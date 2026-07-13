# Afrenergy Finance Data Pipeline

A Databricks Lakeflow Spark Declarative Pipeline for generating and managing synthetic Microsoft Dynamics 365 Finance & Operations (D365 F&O) data for testing and development purposes.

## Overview

This pipeline creates realistic synthetic data for 10 core D365 Finance & Operations tables, enabling testing and development without requiring access to production BYOD (Bring Your Own Database) credentials. The generated data mimics real-world financial and operational patterns for a solar energy company.

## Features

* **Reproducible synthetic data generation** with controlled randomization
* **10 interconnected D365 F&O tables** with referential integrity
* **Unity Catalog integration** for centralized data governance
* **Medallion architecture ready** for Bronze/Silver/Gold transformations
* **Time-series data** spanning 2024-2026 with realistic temporal relationships

## Generated Tables

| Table | Records | Description |
| --- | --- | --- |
| `mainaccount` | 150 | Chart of accounts (Assets, Liabilities, Equity, Revenue, Expenses, COGS) |
| `dimensionattributevalue` | 35+ | Financial dimensions (Department, CostCenter, Location, BusinessUnit) |
| `exchangerate` | 1,460 | Daily currency exchange rates (USD, EUR, GBP, ZAR) for 365 days |
| `custtable` | 500 | Customer master data across 5 African countries |
| `custinvoicejour` | 800 | Customer invoices with payment terms and multi-currency support |
| `projtable` | 200 | Project master data (Time & Material, Fixed Price, Internal, etc.) |
| `projtransposting` | 1,000 | Project transactions (Labor, Material, Expenses, Revenue) |
| `generaljournalentry` | 300 | General journal headers |
| `generaljournalaccountentry` | 600 | General journal lines with balanced debits/credits |
| `ledgerjournaltable` | 150 | Ledger journal headers |

## Target Schema

```
Catalog: solarafrica_finance
Schema: synthetic_data
```

All tables are created in `solarafrica_finance.synthetic_data` and can be easily referenced from downstream pipelines.

## Prerequisites

* Databricks workspace with Unity Catalog enabled
* Access to create catalogs and schemas
* Cluster with DBR 13.3+ (recommended)
* Permissions to write to the target catalog

## Quick Start

### 1. Clone this Repository

```bash
git clone https://github.com/yourusername/afrenergy-pipeline.git
```

### 2. Import to Databricks

Import the notebook to your Databricks workspace:
* Navigate to **Workspace** → **Import**
* Select `explorations/generate_synthetic_data`
* Choose your target folder

### 3. Configure Target Location

Update the configuration section in Cell 1 if needed:

```python
CATALOG = "solarafrica_finance"
SCHEMA = "synthetic_data"
```

### 4. Run the Notebook

Execute both cells in sequence:
* **Cell 1**: Generates tables 1-4 (MainAccount, Dimensions, ExchangeRate, Customers)
* **Cell 2**: Generates tables 5-10 (Invoices, Projects, Transactions, Journals)

## Data Characteristics

### Temporal Coverage
* **Date range**: January 1, 2024 → June 30, 2026
* **Exchange rates**: Daily granularity for 365 days (2025)
* **Transactions**: Realistic created/modified timestamps with proper sequencing

### Geographic Scope
* **Primary region**: Southern Africa (ZA, BW, NA, ZM, MZ)
* **Currencies**: ZAR (primary), USD, EUR, GBP
* **Company**: Solar energy focus with cross-industry customers

### Data Integrity
* Foreign key relationships maintained (customers → invoices → projects)
* Balanced journal entries (debits = credits)
* Realistic business rules (modified date ≥ created date, due date > invoice date)
* 10% blocked customers for testing filtering logic

## Pipeline Integration

### Reading Synthetic Data in Pipelines

**Python (Streaming Table)**
```python
from pyspark import pipelines as dp

@dp.table()
def bronze_customers():
    return spark.readStream.table("solarafrica_finance.synthetic_data.custtable")
```

**SQL (Materialized View)**
```sql
CREATE OR REFRESH MATERIALIZED VIEW silver_customer_summary AS
SELECT 
    CUSTGROUP,
    COUNTRYREGIONID,
    COUNT(*) as customer_count,
    SUM(CASE WHEN BLOCKED = 1 THEN 1 ELSE 0 END) as blocked_count
FROM solarafrica_finance.synthetic_data.custtable
GROUP BY CUSTGROUP, COUNTRYREGIONID
```

## Project Structure

```
afrenergy-pipeline/
├── explorations/
│   └── generate_synthetic_data        # Main data generation notebook
├── transformations/                    # Pipeline transformations (add yours here)
│   ├── bronze/                        # Raw data ingestion
│   ├── silver/                        # Cleaned/validated data
│   └── gold/                          # Business-level aggregations
└── README.md                          # This file
```

## Use Cases

* **Pipeline development and testing** without production data access
* **Performance benchmarking** with realistic data volumes
* **Training and demos** for D365 F&O analytics
* **CI/CD testing** with reproducible datasets
* **Schema evolution testing** with version-controlled data

## Customization

### Adjust Record Volumes

Modify the range parameters in each table generation section:

```python
# Increase customers from 500 to 1000
for i in range(1000):  # Changed from 500
    ...
```

### Add Custom Dimensions

Extend the dimension types in section 2:

```python
dim_types = [
    ("Department", ["FIN", "HR", "IT", "OPS", "SALES", "MKT"]),
    ("CostCenter", [f"CC{i:03d}" for i in range(1, 21)]),
    ("Location", ["JNB", "CPT", "DBN", "PTA", "PLZ"]),
    ("BusinessUnit", ["BU01", "BU02", "BU03", "BU04"]),
    ("Region", ["North", "South", "East", "West"]),  # Add your own
]
```

### Change Date Ranges

Update the timestamp generation function:

```python
generate_timestamps(num_rows, start_date="2023-01-01", end_date="2026-12-31")
```

## Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/new-table`)
3. Add your changes with tests
4. Submit a pull request

## License

MIT License - see LICENSE file for details

## Support

For issues or questions:
* Open an issue on GitHub
* Contact: tatendanamasasu514@gmail.com

## Acknowledgments

Built for Afrenergy using Databricks Lakeflow and Unity Catalog.

---

**Note**: This generates synthetic data for testing purposes only. Do not use this data for production financial reporting or compliance purposes.
