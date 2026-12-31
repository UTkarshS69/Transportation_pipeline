Transportation Pipeline

Animated data flow from S3 through Bronze, Silver and Gold

A Databricks data engineering project that turns raw Goodscab city and trip files into analytics-ready trip data. It uses PySpark declarative pipelines (pyspark.pipelines), Auto Loader, Delta Lake and a medallion architecture (Bronze → Silver → Gold).

Contents

Data sources · Architecture · Bronze · Silver · Gold · Structure · How to run

Data sources
Source	Location	Columns used
City	s3://goodscab-us1/data-store/city/	city_id, city_name
Trips	s3://goodscab-us1/data-store/trips/	trip_id, date, city_id, passenger_type, distance_travelled(km), fare_amount, passenger_rating, driver_rating
Calendar	Generated in the pipeline	from start_date to end_date
Architecture
Auto Loader
Auto CDC
S3 city CSV
bronze.city
silver.city
S3 trips CSV
bronze.trips
trips_silver_staging
silver.trips
start_date / end_date
silver.calendar
gold.fact_trips
10 city views
Bronze
Table	Type	How it loads
transportation.bronze.city	Materialized view	Batch CSV read, PERMISSIVE mode
transportation.bronze.trips	Streaming table	Auto Loader (cloudFiles), up to 100 files per trigger, unexpected data goes to the rescued data column

Both add file_name and ingest_datetime. In trips, distance_travelled(km) is renamed to distance_travelled_km.

Silver

silver.city keeps city_id and city_name, with Bronze and Silver timestamps.

silver.trips renames columns and upserts by id (SCD type 1), ordered by silver_ingest_datetime, so only one row per trip is kept.

Bronze	Silver
trip_id	id
date	business_date
passenger_type	passenger_category
distance_travelled_km	distance_travelled_kms
fare_amount	sales_amt
silver.trips
trips_silver_staging
bronze.trips
silver.trips
trips_silver_staging
bronze.trips
new rows (stream)
rename, cast, check quality
insert new id or update existing id

Data quality expectations record violations but do not drop rows:

Expectation	Rule
valid_date	year of business_date is 2020 or later
valid_driver_rating	between 1 and 10
valid_passenger_rating	between 1 and 10

silver.calendar has one row per day with date_key, year, month, quarter, week, day names, is_weekend, is_weekday, is_holiday and holiday_name. Holidays are Republic Day (26 Jan), Independence Day (15 Aug) and Gandhi Jayanti (2 Oct).

Gold

transportation.gold.fact_trips is a view joining trips to city (city_id) and calendar (business_date = date). Trips with no match in either are left out. is_holiday appears as national_holiday.

City view	city_id
fact_trips_jaipur	RJ01
fact_trips_lucknow	UP01
fact_trips_surat	GJ01
fact_trips_vadodara	GJ02
fact_trips_kochi	KL01
fact_trips_indore	MP01
fact_trips_chandigarh	CH01
fact_trips_visakhapatnam	AP01
fact_trips_coimbatore	TN01
fact_trips_mysore	KA01
Repository structure
text
_Gittransportation_pipeline/
├── project_transportation/
│   └── project_setup.ipynb      # catalog and schemas
└── transformations/
    ├── Bronze/  city.py, trips.py
    ├── Silver/  city.py, trips.py, calender.py
    └── Gold/    trips_gold.sql + 10 city view files
How to run
Run project_setup
Create pipeline
Set start_date and end_date
Run pipeline
Give your Databricks workspace read access to your S3 location, and update SOURCE_PATH in both Bronze files.
Run project_setup.ipynb. The catalog_name widget defaults to transportation; the pipeline files use that name directly.
Create a pipeline that includes the transformations folder.
Add start_date and end_date (YYYY-MM-DD) to the pipeline configuration, covering all trip dates.
Run the pipeline.
