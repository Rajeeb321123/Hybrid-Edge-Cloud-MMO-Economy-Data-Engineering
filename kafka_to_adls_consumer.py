import os
import time
import json
import logging
import pandas as pd
from kafka import KafkaConsumer
from azure.storage.filedatalake import DataLakeServiceClient
from azure.core.exceptions import AzureError
import os
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURATION ---
# Replace these with your actual Azure details from Phase 0

# Load the hidden keys from the .env file
load_dotenv()

# --- CONFIGURATION ---
STORAGE_ACCOUNT = os.getenv("STORAGE_ACCOUNT")
STORAGE_KEY = os.getenv("STORAGE_KEY")
COSMOS_URI = os.getenv("COSMOS_URI")
COSMOS_KEY = os.getenv("COSMOS_KEY")
BATCH_SIZE = 500 # Upload a file to Azure every 500 messages

def get_adls_client():
    """Authenticates and returns a connection to Azure Data Lake."""
    try:
        account_url = f"https://{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
        service_client = DataLakeServiceClient(account_url, credential=STORAGE_ACCOUNT_KEY)
        return service_client.get_file_system_client(file_system=CONTAINER_NAME)
    except Exception as e:
        logging.error(f"Failed to connect to Azure: {e}")
        return None

def upload_to_adls(df, adls_client):
    """Saves DataFrame to Parquet and uploads it to ADLS."""
    # Create a unique filename based on the current Unix timestamp
    file_name = f"telemetry_batch_{int(time.time())}.parquet"
    local_path = f"./{file_name}"

    try:
        # 1. Save locally as Parquet (Columnar format optimized for big data)
        df.to_parquet(local_path, index=False)
        
        # 2. Upload to Azure
        file_client = adls_client.get_file_client(file_name)
        with open(local_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
            
        logging.info(f"Successfully uploaded {file_name} ({len(df)} records) to Azure Data Lake.")
        
    except AzureError as e:
        logging.error(f"Azure Upload Error: {e}")
    finally:
        # 3. Clean up the local file so your laptop doesn't run out of space
        if os.path.exists(local_path):
            os.remove(local_path)

if __name__ == "__main__":
    adls_client = get_adls_client()
    if not adls_client:
        exit(1)

    # Initialize Kafka Consumer
    consumer = KafkaConsumer(
        'economy_telemetry',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest', # Start reading from the beginning if restarting
        enable_auto_commit=True,
        group_id='azure_data_lake_ingester',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    logging.info("Listening for telemetry on Kafka topic 'economy_telemetry'...")
    
    buffer = []
    
    try:
        for message in consumer:
            buffer.append(message.value)
            
            # When the buffer reaches the batch size, trigger the upload
            if len(buffer) >= BATCH_SIZE:
                df = pd.DataFrame(buffer)
                upload_to_adls(df, adls_client)
                buffer = [] # Clear the buffer for the next batch
                
    except KeyboardInterrupt:
        logging.info("Consumer shutdown requested.")
        # Upload any remaining data in the buffer before exiting
        if len(buffer) > 0:
            logging.info(f"Uploading final batch of {len(buffer)} records...")
            df = pd.DataFrame(buffer)
            upload_to_adls(df, adls_client)
    finally:
        consumer.close()