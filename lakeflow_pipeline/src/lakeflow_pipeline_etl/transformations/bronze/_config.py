"""
Bronze Layer Configuration for D365 F&O Data Ingestion

This module contains shared configuration for connecting to Azure SQL Database (BYOD)
and ingesting data into the solarafrica_finance.bronze_raw schema.

Credentials are retrieved from Azure Key Vault via Databricks secret scope.

NOTE: BYOD connection code is currently commented out until Azure Key Vault is configured.
      For testing, use read_from_synthetic_data() to read from synthetic data tables.
      
      To enable BYOD connection, uncomment the functions below after setting up 
      the 'kv' secret scope with these secrets:
      - byod-server
      - byod-database
      - byod-username
      - byod-password
"""

# Standard library imports for date/time manipulation
from datetime import datetime, timedelta

# PySpark imports for DataFrame operations and built-in functions
from pyspark.sql import SparkSession, functions as F

# ============================================================================
# Spark Session Setup
# ============================================================================

# Get or create SparkSession - this is the entry point for all PySpark functionality
# In Databricks pipelines, the session is already initialized and available globally
spark = SparkSession.builder.getOrCreate()

# ============================================================================
# Unity Catalog Target Configuration
# ============================================================================

# Catalog name where all tables will be created
CATALOG_NAME = "solarafrica_finance"

# Schema (database) name within the catalog for bronze layer tables
BRONZE_SCHEMA = "bronze_raw"

# Schema name for synthetic test data
SYNTHETIC_SCHEMA = "synthetic_data"

# Source system identifier - used in audit columns to track data origin
SOURCE_SYSTEM = "d365_fo"

# ============================================================================
# Data Source Mode Configuration
# ============================================================================

# Set to True to use synthetic data, False to use BYOD (when credentials are configured)
USE_SYNTHETIC_DATA = True  # Change to False when BYOD credentials are ready

# For synthetic data: Set to False to do full load, True for incremental
# IMPORTANT: Set to False for initial load to populate all tables!
SYNTHETIC_INCREMENTAL = False  # Set to True after initial full load completes

# ============================================================================
# Azure Key Vault Secret Scope Configuration
# ============================================================================

# Name of the Databricks secret scope that connects to Azure Key Vault
# This scope must be created in Databricks before the pipeline can access credentials
SECRET_SCOPE = "kv"  # Change this to your secret scope name if different

# ============================================================================
# BYOD Azure SQL Database Configuration (COMMENTED OUT - CREDENTIALS NOT SET)
# ============================================================================
# These functions retrieve connection details from Azure Key Vault
# Uncomment after creating the secret scope and adding the required secrets

# # SQL Server default port
# BYOD_PORT = 1433

# def get_byod_server():
#     """
#     Retrieves the Azure SQL Server hostname from Key Vault.
#     
#     Returns:
#         str: Server hostname (e.g., 'myserver.database.windows.net')
#     """
#     return dbutils.secrets.get(scope=SECRET_SCOPE, key="byod-server")

# def get_byod_database():
#     """
#     Retrieves the BYOD database name from Key Vault.
#     
#     Returns:
#         str: Database name
#     """
#     return dbutils.secrets.get(scope=SECRET_SCOPE, key="byod-database")

# def get_jdbc_url():
#     """
#     Constructs the JDBC connection URL for Azure SQL Database.
#     
#     The URL includes:
#     - Server hostname and port
#     - Database name
#     - SSL encryption settings
#     - Connection timeout
#     
#     Returns:
#         str: Complete JDBC URL for SQL Server connection
#     """
#     server = get_byod_server()
#     database = get_byod_database()
#     return f"jdbc:sqlserver://{server}:{BYOD_PORT};database={database};encrypt=true;trustServerCertificate=false;loginTimeout=30;"

# def get_connection_properties():
#     """
#     Retrieves SQL authentication credentials from Key Vault and returns
#     them as a properties dictionary for JDBC connection.
#     
#     Returns:
#         dict: Connection properties including:
#             - user: SQL authentication username
#             - password: SQL authentication password
#             - driver: JDBC driver class name
#     """
#     return {
#         "user": dbutils.secrets.get(scope=SECRET_SCOPE, key="byod-username"),
#         "password": dbutils.secrets.get(scope=SECRET_SCOPE, key="byod-password"),
#         "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
#     }

# ============================================================================
# Incremental Load Configuration
# ============================================================================

def get_incremental_filter_date(lookback_days=1):
    """
    Calculates the cutoff date for incremental data loads.
    
    This function is used to filter source data to only fetch records modified
    within the specified lookback window. This enables incremental processing
    instead of full table scans.
    
    Args:
        lookback_days: Number of days to look back from current date (default: 1)
                      For example, lookback_days=1 returns yesterday's date
    
    Returns:
        str: Date string in format 'YYYY-MM-DD HH:MM:SS' to use in SQL WHERE clauses
    
    Example:
        If current date is 2026-06-30 10:00:00 and lookback_days=1,
        returns '2026-06-29 10:00:00'
    """
    # Calculate the cutoff date by subtracting lookback days from now
    cutoff_date = datetime.now() - timedelta(days=lookback_days)
    
    # Format as string compatible with SQL Server datetime comparison
    return cutoff_date.strftime("%Y-%m-%d %H:%M:%S")

# ============================================================================
# Audit Columns
# ============================================================================

def add_audit_columns(df):
    """
    Adds standard audit metadata columns to track data lineage and ingestion timing.
    
    These columns are added to every bronze layer table to enable:
    - Data lineage tracking (when was this data ingested?)
    - Partitioning by ingestion date for performance
    - Filtering and troubleshooting based on load date
    - Source system identification
    
    Args:
        df: Input DataFrame from source system
    
    Returns:
        DataFrame with three additional columns:
        - _ingestion_timestamp: Exact timestamp when data was loaded (used for tracking)
        - _ingestion_date: Date only (used for partitioning)
        - _source_system: Identifier of the source system (e.g., 'd365_fo')
    """
    return (
        df
        # Add exact timestamp of when this record was ingested
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        # Add date for partitioning (more efficient than timestamp partitioning)
        .withColumn("_ingestion_date", F.current_date())
        # Add source system identifier as a constant value
        .withColumn("_source_system", F.lit(SOURCE_SYSTEM))
    )

# ============================================================================
# Synthetic Data Read Function (FOR TESTING)
# ============================================================================

def read_from_synthetic_data(table_name, modified_date_column="MODIFIEDDATETIME", incremental=True, lookback_days=1):
    """
    Reads data from synthetic test data tables in Unity Catalog.
    
    This function reads from solarafrica_finance.synthetic_data schema which contains
    sample D365 F&O data for pipeline testing without needing BYOD credentials.
    
    The function supports both full loads and incremental loads based on the
    modified timestamp column, mimicking the behavior of read_from_byod().
    
    NOTE: For initial data load, set SYNTHETIC_INCREMENTAL = False in this config file
          to do a full load of all synthetic data. After the initial load completes,
          change it back to True for incremental processing.
    
    Args:
        table_name: Name of the table to read (e.g., 'CustTable', 'MainAccount')
                   This should match the BYOD table name (case-preserved)
        modified_date_column: Name of the timestamp column for incremental filtering
                             (default: 'MODIFIEDDATETIME' - standard in D365)
        incremental: Whether to apply incremental filter (default: True)
                    Set to False for initial full load or reference data
        lookback_days: Number of days to look back for incremental loads (default: 1)
                      For example, 1 means "fetch all records modified in last 24 hours"
    
    Returns:
        DataFrame: Data from the synthetic data table
    
    Example Usage:
        # Incremental load - fetch last 24 hours of changes
        df = read_from_synthetic_data("CustTable")
        
        # Full load - fetch entire table
        df = read_from_synthetic_data("MainAccount", incremental=False)
        
        # Custom lookback - fetch last 7 days
        df = read_from_synthetic_data("ExchangeRate", lookback_days=7)
    """
    # Construct full table path in Unity Catalog (preserve case from table_name)
    full_table_name = f"{CATALOG_NAME}.{SYNTHETIC_SCHEMA}.{table_name}"
    
    # Read the full table from Unity Catalog
    df = spark.read.table(full_table_name)
    
    # Override incremental flag with SYNTHETIC_INCREMENTAL setting
    # This allows us to control full vs incremental loads globally
    if SYNTHETIC_INCREMENTAL and incremental:
        # ---- INCREMENTAL LOAD PATH ----
        # Calculate the filter date based on lookback window
        filter_date = get_incremental_filter_date(lookback_days)
        
        # Apply WHERE filter to get only recently modified records
        # This mimics the incremental behavior of BYOD JDBC queries
        df = df.filter(F.col(modified_date_column) >= F.lit(filter_date))
    
    # Return the DataFrame (either filtered or full, based on incremental flag)
    return df

# ============================================================================
# Unified Read Function (ROUTES TO SYNTHETIC OR BYOD)
# ============================================================================

def read_from_byod(table_name, modified_date_column="MODIFIEDDATETIME", incremental=True, lookback_days=1):
    """
    Routes to either synthetic data or BYOD based on USE_SYNTHETIC_DATA flag.
    
    This function acts as a router that switches between:
    - Synthetic test data (when USE_SYNTHETIC_DATA = True)
    - BYOD Azure SQL Database (when USE_SYNTHETIC_DATA = False and credentials are configured)
    
    When USE_SYNTHETIC_DATA is True, it reads from solarafrica_finance.synthetic_data.
    When False, it attempts to read from BYOD (raises error if credentials not configured).
    
    Args:
        table_name: Name of the table in BYOD database (e.g., 'CustTable', 'MainAccount')
        modified_date_column: Name of the timestamp column for incremental filtering
                             (default: 'MODIFIEDDATETIME' - standard in D365)
        incremental: Whether to apply incremental filter (default: True)
                    Set to False for initial full load or reference data
        lookback_days: Number of days to look back for incremental loads (default: 1)
                      For example, 1 means "fetch all records modified in last 24 hours"
    
    Returns:
        DataFrame: Data from synthetic data or BYOD depending on configuration
    
    Raises:
        NotImplementedError: If USE_SYNTHETIC_DATA is False but BYOD credentials not configured
    
    Example Usage:
        # Incremental load - uses current configuration (synthetic or BYOD)
        df = read_from_byod("CustTable")
        
        # Full load
        df = read_from_byod("MainAccount", incremental=False)
        
        # Custom lookback
        df = read_from_byod("ExchangeRate", lookback_days=7)
    """
    if USE_SYNTHETIC_DATA:
        # Use synthetic test data from Unity Catalog
        return read_from_synthetic_data(
            table_name=table_name,
            modified_date_column=modified_date_column,
            incremental=incremental,
            lookback_days=lookback_days
        )
    else:
        # Attempt to use BYOD - will fail if credentials not configured
        raise NotImplementedError(
            f"BYOD connection not configured. "
            f"Azure Key Vault credentials must be set up before reading from table '{table_name}'. "
            f"To use synthetic data for testing, set USE_SYNTHETIC_DATA = True in _config.py"
        )

# ============================================================================
# PRODUCTION BYOD IMPLEMENTATION (COMMENTED OUT)
# ============================================================================
# Uncomment and replace the else block in read_from_byod() after configuring Azure Key Vault:

# else:
#     # ---- PRODUCTION BYOD PATH ----
#     # Get JDBC connection URL from Key Vault credentials
#     jdbc_url = get_jdbc_url()
#     
#     # Get authentication properties from Key Vault
#     connection_props = get_connection_properties()
#     
#     if incremental:
#         # ---- INCREMENTAL LOAD PATH ----
#         # Calculate the filter date based on lookback window
#         filter_date = get_incremental_filter_date(lookback_days)
#         
#         # Build a SQL query with WHERE clause to filter modified records
#         # Note: This is a subquery that JDBC will push down to SQL Server
#         query = f"(SELECT * FROM {table_name} WHERE {modified_date_column} >= '{filter_date}') AS filtered_data"
#         
#         # Execute the filtered query against BYOD
#         return spark.read.jdbc(url=jdbc_url, table=query, properties=connection_props)
#     else:
#         # ---- FULL LOAD PATH ----
#         # Read entire table without filtering (used for initial load or reference data)
#         return spark.read.jdbc(url=jdbc_url, table=table_name, properties=connection_props)
