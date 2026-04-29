import os
import urllib.request
import subprocess
import logging


from dotenv import load_dotenv


# Load the hidden keys from the .env file
load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- AZURE CONFIGURATION ---
# Replace with your actual Azure Resource Group name
RESOURCE_GROUP = os.getenv("RESOURCE_GROUP")
STORAGE_ACCOUNT = os.getenv("STORAGE_ACCOUNT")
COSMOS_ACCOUNT = os.getenv("COSMOS_ACCOUNT")

def get_current_ip():
    """Fetches the laptop's current public IP address."""
    try:
        ip = urllib.request.urlopen('https://api.ipify.org').read().decode('utf8')
        logging.info(f"Laptop current Public IP detected: {ip}")
        return ip
    except Exception as e:
        logging.error(f"Could not determine IP: {e}")
        return None

def update_azure_firewalls(ip_address):
    """Uses Azure CLI to dynamically whitelist the laptop's current IP."""
    
    logging.info(f"Injecting {ip_address} into Azure Data Lake Firewall...")
    storage_cmd = f"az storage account network-rule add -g {RESOURCE_GROUP} --account-name {STORAGE_ACCOUNT} --ip-address {ip_address}"
    subprocess.run(storage_cmd, shell=True, check=True, stdout=subprocess.DEVNULL)
    
    logging.info(f"Injecting {ip_address} into Azure Cosmos DB Firewall...")
    cosmos_cmd = f"az cosmosdb network-rule add -g {RESOURCE_GROUP} -n {COSMOS_ACCOUNT} --ip-address {ip_address}"
    subprocess.run(cosmos_cmd, shell=True, check=True, stdout=subprocess.DEVNULL)
    
    logging.info("Firewall synchronization complete. Environment unlocked for this laptop.")

if __name__ == "__main__":
    current_ip = get_current_ip()
    if current_ip:
        update_azure_firewalls(current_ip)