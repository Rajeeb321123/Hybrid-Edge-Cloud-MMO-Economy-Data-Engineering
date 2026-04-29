import logging
from azure.storage.filedatalake import DataLakeServiceClient
from azure.cosmos import CosmosClient
import os
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')



# Load the hidden keys from the .env file
load_dotenv()

# --- CONFIGURATION ---
STORAGE_ACCOUNT = os.getenv("STORAGE_ACCOUNT")
STORAGE_KEY = os.getenv("STORAGE_KEY")
COSMOS_URI = os.getenv("COSMOS_URI")
COSMOS_KEY = os.getenv("COSMOS_KEY")




DATALAKE_CONTAINERS = ["raw-telemetry", "market-state", "processed-prices"]

def clean_data_lake():
    """Deletes all files inside the specified Data Lake containers."""
    logging.info("Starting Azure Data Lake cleanup...")
    try:
        service_url = f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net"
        service_client = DataLakeServiceClient(account_url=service_url, credential=STORAGE_KEY)

        for container_name in DATALAKE_CONTAINERS:
            file_system_client = service_client.get_file_system_client(file_system=container_name)
            
            # List all files/directories in the container
            paths = file_system_client.get_paths()
            deleted_count = 0
            
            for path in paths:
                # FIX: Check if it is a file before trying to delete it!
                if not path.is_directory:
                    file_system_client.delete_file(path.name)
                    deleted_count += 1
                
            logging.info(f"Deleted {deleted_count} files from '{container_name}'.")

    except Exception as e:
        logging.error(f"Failed to clean Data Lake: {e}")

def clean_cosmos_db():
    """Deletes all documents inside the Cosmos DB MarketPrices container."""
    logging.info("Starting Cosmos DB cleanup...")
    try:
        client = CosmosClient(COSMOS_URI, credential=COSMOS_KEY)
        database = client.get_database_client("MMO_State")
        container = database.get_container_client("MarketPrices")

        # FIX: We must query both the ID and the specific Partition Key
        items = list(container.query_items(
            query="SELECT c.id, c.star_system FROM c",
            enable_cross_partition_query=True
        ))
        
        deleted_count = 0
        for item in items:
            # FIX: We now pass the correct star_system partition key to the delete command
            container.delete_item(item=item['id'], partition_key=item['star_system'])
            deleted_count += 1
            
        logging.info(f"Deleted {deleted_count} documents from Cosmos DB 'MarketPrices'.")

    except Exception as e:
        logging.error(f"Failed to clean Cosmos DB: {e}")

if __name__ == "__main__":
    import sys
    
    # If Airflow triggers it with the --force flag, bypass the prompt
    if len(sys.argv) > 1 and sys.argv[1] == "--force":
        logging.info("Running automated headless cleanup via Airflow...")
        clean_data_lake()
        clean_cosmos_db()
        logging.info("Automated cleanup complete.")
    else:
        # Standard manual prompt for when you run it locally
        print("\n" + "="*50)
        print("⚠️  WARNING: AZURE ENVIRONMENT RESET ⚠️")
        print("="*50)
        print("This will permanently delete all data in:")
        print(" - ADLS: raw-telemetry, market-state, processed-prices")
        print(" - Cosmos DB: MarketPrices table")
        
        confirm = input("\nAre you sure you want to proceed? (yes/no): ")
        
        if confirm.lower() == 'yes':
            clean_data_lake()
            clean_cosmos_db()
            logging.info("Environment successfully reset to a fresh state!")
        else:
            logging.info("Cleanup aborted by user.")