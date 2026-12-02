# Azure Databricks Airbnb ETL

Bronze, Silver, and Gold medallion ETL pipeline on Azure Databricks for Belgian Inside Airbnb datasets (Antwerp, Brussels, and Ghent).

Three Databricks notebooks ingest raw CSV and GeoJSON files from Azure Blob Storage into Parquet (Bronze), clean and join listings, calendars, and neighbourhood boundaries into Delta tables (Silver), and model a star schema in Delta Lake (Gold).

## Pipeline stages

| Stage | Notebook | Input | Output |
|---|---|---|---|
| Bronze | `azure-databricks-Airbnb data ingestion (bronze).py` | Raw `*_listings_detailed.csv`, `*_calendar.csv`, `*_neighbourhoods.geojson` mounted at `/mnt/airbnbdata` | Raw Parquet files under `/mnt/airbnbdata/bronze/` |
| Silver | `azure-databricks-Airbnb data cleaning (silver).py` | Bronze Parquet files | Cleaned, joined Delta tables (`*_listings_data_geo_combined.delta`) under `/mnt/airbnbdata/silver/` |
| Gold | `azure-databricks-Airbnb data modelling (gold).py` | Silver Delta tables | 5 Delta star-schema tables under `/mnt/airbnbdata/gold/` |

## Gold star schema

- `Fact_Listing`: listing-level metrics joined across Antwerp, Brussels, and Ghent.
- `Dim_Host`: deduplicated host attributes (`HostID`, `host_name`, `host_is_superhost`, listing counts, response time).
- `Dim_Property_Details`: property type, room type, capacity, bedrooms, beds, amenities, and coordinates.
- `Dim_Neighbourhood`: standardised neighbourhood names and GeoJSON boundaries.
- `Dim_Date`: calendar dates and availability dimensions.

## Stack

- Azure Databricks (PySpark + Spark SQL)
- Azure Blob Storage / ADLS Gen2 (`dbutils.fs.mount`)
- Parquet (Bronze) and Delta Lake (Silver, Gold)

## Running the notebooks

1. Upload the Inside Airbnb CSV and GeoJSON files for Antwerp, Brussels, and Ghent to an Azure Blob Storage container.
2. Import the three `.py` notebooks into an Azure Databricks workspace.
3. Update the storage URI and account key in the `dbutils.fs.mount(...)` cell of the Bronze notebook.
4. Run the notebooks in order: Bronze, Silver, then Gold.
