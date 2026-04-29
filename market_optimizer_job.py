import os
import platform
import logging
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, lit, when, round as spark_round, expr
from azure.cosmos import CosmosClient
from azure.storage.filedatalake import DataLakeServiceClient
import os
from dotenv import load_dotenv

# Load the hidden keys from the .env file
load_dotenv()

# --- CROSS-PLATFORM SPARK FIX ---
if platform.system() == "Windows":
    os.environ['HADOOP_HOME'] = r'C:\Users\donra\OneDrive\Desktop\games\DataEngineeringProject\hadoop'
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


# --- CONFIGURATION ---
STORAGE_ACCOUNT = os.getenv("STORAGE_ACCOUNT")
STORAGE_KEY = os.getenv("STORAGE_KEY")
COSMOS_URI = os.getenv("COSMOS_URI")
COSMOS_KEY = os.getenv("COSMOS_KEY")

def run_spark_optimizer():
    """Executes the distributed dynamic elasticity update on market prices."""
    
    logging.info("Initializing PySpark Engine...")
    spark = SparkSession.builder \
        .appName("Economy_Optimization_Engine") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.1") \
        .config(f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net", STORAGE_KEY) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("FATAL")

    raw_path = f"abfss://raw-telemetry@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    state_path = f"abfss://market-state@{STORAGE_ACCOUNT}.dfs.core.windows.net/current_prices"
    output_path = f"abfss://processed-prices@{STORAGE_ACCOUNT}.dfs.core.windows.net/latest_update"

    try:
        logging.info("Reading raw telemetry...")
        try:
            telemetry_df = spark.read.parquet(raw_path)
        except Exception:
            logging.warning("No new telemetry found in the landing zone. Skipping this batch.")
            return False 
        
        # Aggregate Actual Volume (V_actual)
        actual_volume_df = telemetry_df.groupBy("star_system", "commodity").agg(
            _sum("quantity").alias("v_actual")
        )

        # Load Previous State (P_t) 
        # FIX: Instead of createDataFrame for missing state, we map directly to avoid Windows pickling bugs.
        try:
            state_df = spark.read.parquet(state_path).select("star_system", "commodity", "p_t")
            state_df.cache().count() 
            joined_df = actual_volume_df.join(state_df, ["star_system", "commodity"], "outer").fillna({"v_actual": 0.0})
        except Exception:
            logging.warning("No previous state found. Initializing market baseline.")
            joined_df = actual_volume_df.withColumn("p_t", lit(None).cast("double")).fillna({"v_actual": 0.0})

        logging.info("Applying bounded elasticity updates to market prices...")
        
        # --- ZERO-PICKLE BASELINE MAPPING ---
        # Instead of creating a DataFrame, we build native Java SQL expressions
        baseline_data = {
            "tech": {"base_price": 800.0, "target_vol": 500000.0, "volatility": 0.05},
            "metals": {"base_price": 250.0, "target_vol": 500000.0, "volatility": 0.03},
            "fuel": {"base_price": 80.0, "target_vol": 500000.0, "volatility": 0.02},
            "food": {"base_price": 15.0, "target_vol": 500000.0, "volatility": 0.01}
        }

        # Default fallback values
        bp_expr = lit(100.0)
        tv_expr = lit(500000.0)
        vol_expr = lit(0.01)

        # Dynamically build the nested WHEN/OTHERWISE statements
        for comm, vals in baseline_data.items():
            bp_expr = when(col("commodity") == comm, lit(vals["base_price"])).otherwise(bp_expr)
            tv_expr = when(col("commodity") == comm, lit(vals["target_vol"])).otherwise(tv_expr)
            vol_expr = when(col("commodity") == comm, lit(vals["volatility"])).otherwise(vol_expr)

        calc_df = joined_df.withColumn("base_price", bp_expr) \
                           .withColumn("target_vol", tv_expr) \
                           .withColumn("volatility", vol_expr)

        # Set default base prices for missing/new data
        calc_df = calc_df.withColumn("p_t", when(col("p_t").isNull(), col("base_price")).otherwise(col("p_t")))

        # --- NEW MATH: Tanh Bounded Elasticity ---
        updated_df = calc_df.withColumn(
            "price_multiplier", 
            lit(1.0) + (col("volatility") * expr("tanh((target_vol - v_actual) / target_vol)"))
        ).withColumn(
            "p_t_plus_1", col("p_t") * col("price_multiplier")
        )

        # Hard floor at 1.0 just in case
        final_df = updated_df.withColumn(
            "new_price", when(col("p_t_plus_1") < 1.0, 1.0).otherwise(col("p_t_plus_1"))
        ).select(
            "star_system", "commodity", spark_round("new_price", 2).alias("price"), "v_actual"
        )

        # Save new state
        final_df.withColumnRenamed("price", "p_t").write.mode("overwrite").parquet(state_path)
        
        # Save output for Cosmos DB
        final_df.write.mode("overwrite").parquet(output_path)
        logging.info("PySpark optimization complete. Data staged for Cosmos DB.")
        
        # Clean up the landing zone
        try:
            service_url = f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net"
            service_client = DataLakeServiceClient(account_url=service_url, credential=STORAGE_KEY)
            file_system_client = service_client.get_file_system_client(file_system="raw-telemetry")
            
            deleted_count = 0
            for path in file_system_client.get_paths():
                if not path.is_directory:
                    file_system_client.delete_file(path.name)
                    deleted_count += 1
            logging.info(f"Swept {deleted_count} raw files from landing zone for the next batch.")
        except Exception as e:
            logging.warning(f"Could not clear landing zone: {e}")

        return True

    except Exception as e:
        logging.error(f"Spark Job Failed: {e}")
        return False
    finally:
        spark.stop()

def push_to_cosmos():
    """Reads the processed Parquet and pushes to the serving layer."""
    import pandas as pd
    
    logging.info("Pushing updated state to Cosmos DB...")
    client = CosmosClient(COSMOS_URI, credential=COSMOS_KEY)
    database = client.get_database_client("MMO_State")
    container = database.get_container_client("MarketPrices")

    storage_options = {'account_key': STORAGE_KEY}
    df = pd.read_parquet(
        f"abfss://processed-prices@{STORAGE_ACCOUNT}.dfs.core.windows.net/latest_update", 
        storage_options=storage_options
    )

    df['id'] = df['star_system'] + "_" + df['commodity']

    records = df.to_dict('records')
    for doc in records:
        container.upsert_item(doc)
        
    logging.info(f"Successfully upserted {len(records)} price updates to Cosmos DB.")

if __name__ == "__main__":
    if run_spark_optimizer():
        push_to_cosmos()