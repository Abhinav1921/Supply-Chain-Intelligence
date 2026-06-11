import os
import sys
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType, DateType
from pyspark.sql.window import Window

# Add current directory to path to import data_governance
sys.path.append(os.path.dirname(__file__))
from data_governance import run_governance_checks

# Set JAVA_HOME to the local OpenJDK found in the system
os.environ["JAVA_HOME"] = r"C:\Program Files\Tableau\Tableau Public 2025.3\bin\jre"

# Set HADOOP_HOME and add hadoop/bin to system path for Spark on Windows
os.environ["HADOOP_HOME"] = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "hadoop"))
os.environ["PATH"] += os.path.pathsep + os.path.join(os.environ["HADOOP_HOME"], "bin")

# Path definitions
WORKSPACE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RAW_DATA_PATH = os.path.join(WORKSPACE_DIR, "data", "raw", "DataCoSupplyChainDataset.csv")
PROCESSED_DIR = os.path.join(WORKSPACE_DIR, "data", "processed")
REPORTS_DIR = os.path.join(WORKSPACE_DIR, "reports")

DB_URL = "jdbc:postgresql://127.0.0.1:5433/supply_chain_db"
DB_PROPERTIES = {
    "user": "postgres",
    "driver": "org.postgresql.Driver"
}

def check_and_setup_schema():
    print("Checking if database schema is initialized...")
    schema_file = os.path.join(WORKSPACE_DIR, "scripts", "db_setup.sql")
    if not os.path.exists(schema_file):
        print(f"Schema file not found at {schema_file}")
        return

    try:
        conn = psycopg2.connect(
            host="127.0.0.1",
            port=5433,
            database="supply_chain_db",
            user="postgres"
        )
        cur = conn.cursor()
        
        # Check if FactOrders table exists
        cur.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_name = 'factorders'
            );
        """)
        exists = cur.fetchone()[0]
        
        if not exists:
            print("Database tables not found. Executing db_setup.sql...")
            with open(schema_file, 'r', encoding='utf-8') as f:
                sql_script = f.read()
            cur.execute(sql_script)
            conn.commit()
            print("Database schema initialized successfully.")
        else:
            print("Database schema already initialized.")
            
        cur.close()
        conn.close()
    except Exception as e:
        print(f"Error checking or setting up database schema: {e}")
        raise e

def init_spark():
    print("Initializing PySpark Session with PostgreSQL JDBC Driver...")
    # Add PostgreSQL Maven package for JDBC connection
    spark = SparkSession.builder \
        .appName("SupplyChainIntelligenceETL") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.2") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print("Spark Session initialized successfully.")
    return spark

def clean_and_transform(df):
    print("Transforming dataset and generating business metrics...")
    
    # 1. Parse date columns
    # Raw formats are like '1/31/2018 22:56' or '2/3/2018 22:56'
    df_transformed = df.withColumn("order_timestamp", F.to_timestamp(F.col("order date (DateOrders)"), "M/d/yyyy H:mm")) \
                       .withColumn("shipping_timestamp", F.to_timestamp(F.col("shipping date (DateOrders)"), "M/d/yyyy H:mm"))
                       
    # 2. Synthesize logical metrics
    # Calculate realistic Shipping Cost: Same Day = $20, First Class = $15, Second Class = $10, Standard = $5, multiplied by quantity
    df_transformed = df_transformed.withColumn(
        "shipping_cost",
        F.when(F.col("Shipping Mode") == "Same Day", 20.00) \
         .when(F.col("Shipping Mode") == "First Class", 15.00) \
         .when(F.col("Shipping Mode") == "Second Class", 10.00) \
         .otherwise(5.00) * F.col("Order Item Quantity").cast("double")
    )
    
    # Convert numerical columns
    df_transformed = df_transformed.withColumn("Sales", F.col("Sales").cast("double")) \
                                   .withColumn("Order Item Total", F.col("Order Item Total").cast("double")) \
                                   .withColumn("Order Profit Per Order", F.col("Order Profit Per Order").cast("double")) \
                                   .withColumn("Order Item Quantity", F.col("Order Item Quantity").cast("int")) \
                                   .withColumn("Order Item Discount", F.col("Order Item Discount").cast("double")) \
                                   .withColumn("Order Item Discount Rate", F.col("Order Item Discount Rate").cast("double")) \
                                   .withColumn("Days for shipping (real)", F.col("Days for shipping (real)").cast("int")) \
                                   .withColumn("Days for shipment (scheduled)", F.col("Days for shipment (scheduled)").cast("int"))
                                   
    # Fill nulls with defaults where necessary
    df_transformed = df_transformed.na.fill({
        "Customer Fname": "Unknown",
        "Customer Lname": "Unknown",
        "Customer Segment": "Consumer",
        "Customer City": "Unknown",
        "Customer State": "Unknown",
        "Customer Country": "Unknown",
        "Customer Zipcode": "00000",
        "Product Name": "Unknown",
        "Category Name": "Unknown",
        "Department Name": "Unknown"
    })
    
    return df_transformed

def build_dimensions_and_fact(df, spark):
    print("Building Star Schema Dimensions and Fact tables...")
    
    # 1. DimCustomer
    dim_customer = df.select(
        F.col("Customer Id").alias("customer_key"),
        F.col("Customer Fname").alias("first_name"),
        F.col("Customer Lname").alias("last_name"),
        F.col("Customer Segment").alias("segment"),
        F.col("Customer Street").alias("street"),
        F.col("Customer City").alias("city"),
        F.col("Customer State").alias("state"),
        F.col("Customer Country").alias("country"),
        F.col("Customer Zipcode").alias("zipcode")
    ).distinct()
    
    # 2. DimProduct
    dim_product = df.select(
        F.col("Product Card Id").alias("product_key"),
        F.col("Product Name").alias("product_name"),
        F.col("Product Category Id").alias("category_id"),
        F.col("Category Name").alias("category_name"),
        F.col("Product Price").cast("double").alias("product_price"),
        F.col("Department Id").alias("department_id"),
        F.col("Department Name").alias("department_name"),
        F.col("Product Status").cast("int").alias("product_status")
    ).distinct()
    
    # 3. DimMarket (Generated Key from unique Market & Order Region combinations)
    market_raw = df.select("Market", "Order Region").distinct()
    window_market = Window.orderBy("Market", "Order Region")
    dim_market = market_raw.withColumn("market_key", F.row_number().over(window_market)) \
                           .select(
                               F.col("market_key"),
                               F.col("Market").alias("market_name"),
                               F.col("Order Region").alias("order_region")
                           )
                           
    # 4. DimShipping (Generated Key from unique Shipping Mode, Delivery Status, Late_delivery_risk combinations)
    shipping_raw = df.select("Shipping Mode", "Delivery Status", "Late_delivery_risk").distinct()
    window_shipping = Window.orderBy("Shipping Mode", "Delivery Status")
    dim_shipping = shipping_raw.withColumn("shipping_key", F.row_number().over(window_shipping)) \
                               .select(
                                   F.col("shipping_key"),
                                   F.col("Shipping Mode").alias("shipping_mode"),
                                   F.col("Delivery Status").alias("delivery_status"),
                                   F.col("Late_delivery_risk").cast("int").alias("late_delivery_risk")
                               )
                               
    # 5. DimDate (Extract unique dates from order date and shipping date to form comprehensive date table)
    order_dates = df.select(F.col("order_timestamp").alias("ts"))
    ship_dates = df.select(F.col("shipping_timestamp").alias("ts"))
    all_dates = order_dates.union(ship_dates).filter(F.col("ts").isNotNull()).distinct()
    
    dim_date = all_dates.select(
        F.date_format(F.col("ts"), "yyyyMMdd").cast("int").alias("date_key"),
        F.to_date(F.col("ts")).alias("full_date"),
        F.dayofmonth(F.col("ts")).alias("day"),
        F.month(F.col("ts")).alias("month"),
        F.date_format(F.col("ts"), "MMMM").alias("month_name"),
        F.quarter(F.col("ts")).alias("quarter"),
        F.year(F.col("ts")).alias("year"),
        F.dayofweek(F.col("ts")).alias("day_of_week"),
        F.date_format(F.col("ts"), "EEEE").alias("day_name")
    ).distinct()
    
    # 6. FactOrders
    # Join with DimMarket and DimShipping to get keys
    fact_temp = df.join(dim_market, (df["Market"] == dim_market["market_name"]) & (df["Order Region"] == dim_market["order_region"]), "left") \
                  .join(dim_shipping, (df["Shipping Mode"] == dim_shipping["shipping_mode"]) & 
                                      (df["Delivery Status"] == dim_shipping["delivery_status"]) & 
                                      (df["Late_delivery_risk"] == dim_shipping["late_delivery_risk"]), "left")
                  
    fact_orders = fact_temp.select(
        F.col("Order Item Id").alias("order_item_id"),
        F.col("Order Id").alias("order_id"),
        F.col("Customer Id").alias("customer_key"),
        F.col("Product Card Id").alias("product_key"),
        F.col("market_key"),
        F.col("shipping_key"),
        F.date_format(F.col("order_timestamp"), "yyyyMMdd").cast("int").alias("order_date_key"),
        F.date_format(F.col("shipping_timestamp"), "yyyyMMdd").cast("int").alias("shipping_date_key"),
        F.col("Type").alias("type"),
        F.col("Sales").alias("sales"),
        F.col("Order Item Total").alias("revenue"),
        F.col("Order Profit Per Order").alias("profit"),
        F.col("Order Item Quantity").alias("quantity"),
        F.col("Order Item Discount").alias("discount"),
        F.col("Order Item Discount Rate").alias("discount_rate"),
        F.col("shipping_cost"),
        F.col("Days for shipping (real)").alias("days_shipping_real"),
        F.col("Days for shipment (scheduled)").alias("days_shipping_scheduled"),
        F.col("Order Status").alias("order_status")
    )
    
    return dim_customer, dim_product, dim_market, dim_shipping, dim_date, fact_orders

def save_to_data_lake(customer, product, market, shipping, date, fact):
    print("Writing processed tables to Parquet Data Lake...")
    # Write dimensions
    customer.write.parquet(os.path.join(PROCESSED_DIR, "customer"), mode="overwrite")
    product.write.parquet(os.path.join(PROCESSED_DIR, "product"), mode="overwrite")
    market.write.parquet(os.path.join(PROCESSED_DIR, "market"), mode="overwrite")
    shipping.write.parquet(os.path.join(PROCESSED_DIR, "shipping"), mode="overwrite")
    date.write.parquet(os.path.join(PROCESSED_DIR, "date"), mode="overwrite")
    
    # Partition FactOrders by year to demonstrate enterprise big data partitioning
    # First, join with date dimension to get the year column
    fact_with_year = fact.join(date.select("date_key", "year"), fact["order_date_key"] == date["date_key"], "left")
    fact_with_year.write.partitionBy("year").parquet(os.path.join(PROCESSED_DIR, "orders"), mode="overwrite")
    print("Data Lake load complete.")

def load_to_database(customer, product, market, shipping, date, fact):
    print("Loading processed tables to PostgreSQL Data Warehouse...")
    
    # 1. Truncate all tables via psycopg2 to clear previous data and respect foreign key dependencies
    try:
        conn = psycopg2.connect(
            host="127.0.0.1",
            port=5433,
            database="supply_chain_db",
            user="postgres"
        )
        cur = conn.cursor()
        print("Truncating existing tables in PostgreSQL...")
        cur.execute("TRUNCATE TABLE factorders, dimcustomer, dimproduct, dimmarket, dimshipping, dimdate CASCADE;")
        conn.commit()
        cur.close()
        conn.close()
        print("Truncation complete.")
    except Exception as e:
        print(f"Error during pre-load truncation: {e}")
        raise e
        
    # Helper to load DataFrame using JDBC (using append mode to avoid dropping tables or triggering key errors)
    def jdbc_write(df, table_name):
        print(f"Loading table {table_name}...")
        df.write.format("jdbc") \
                .option("url", DB_URL) \
                .option("dbtable", table_name) \
                .option("user", DB_PROPERTIES["user"]) \
                .option("driver", DB_PROPERTIES["driver"]) \
                .mode("append") \
                .save()
                
    # Load tables. Load dimensions first because of Foreign Key constraints in FactOrders!
    jdbc_write(customer, "dimcustomer")
    jdbc_write(product, "dimproduct")
    jdbc_write(market, "dimmarket")
    jdbc_write(shipping, "dimshipping")
    jdbc_write(date, "dimdate")
    jdbc_write(fact, "factorders")
    
    print("Data Warehouse load complete.")

def main():
    # Ensure database schema is set up before processing
    check_and_setup_schema()
    
    spark = init_spark()
    
    # 1. Extraction: Read raw data
    print(f"Reading raw CSV: {RAW_DATA_PATH}")
    if not os.path.exists(RAW_DATA_PATH):
        print(f"Error: Raw dataset not found at {RAW_DATA_PATH}")
        sys.exit(1)
        
    raw_df = spark.read.csv(RAW_DATA_PATH, header=True, inferSchema=True, encoding="iso-8859-1")
    
    # 2. Data Quality & Governance check on raw data
    print("Running Data Governance and Quality analysis...")
    run_governance_checks(raw_df, spark, REPORTS_DIR)
    
    # 3. Clean and Transform
    transformed_df = clean_and_transform(raw_df)
    
    # 4. Build Star Schema tables
    customer, product, market, shipping, date, fact = build_dimensions_and_fact(transformed_df, spark)
    
    # 5. Save to Data Lake (Parquet)
    save_to_data_lake(customer, product, market, shipping, date, fact)
    
    # 6. Load to PostgreSQL Data Warehouse
    # Ensure tables are created first in database using db_setup.sql before running pipeline
    load_to_database(customer, product, market, shipping, date, fact)
    
    print("\nETL Pipeline Execution Finished Successfully!")
    spark.stop()

if __name__ == "__main__":
    main()
