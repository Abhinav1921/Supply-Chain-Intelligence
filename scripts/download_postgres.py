import os
import sys
import zipfile
import subprocess
import time
import requests

WORKSPACE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
POSTGRES_DIR = os.path.join(WORKSPACE_DIR, "postgres")
ZIP_PATH = os.path.join(WORKSPACE_DIR, "postgres_binaries.zip")
DOWNLOAD_URL = "https://get.enterprisedb.com/postgresql/postgresql-16.2-1-windows-x64-binaries.zip"

DB_PORT = 5433
DB_USER = "postgres"
DB_NAME = "supply_chain_db"
DATA_DIR = os.path.join(POSTGRES_DIR, "data")
LOG_FILE = os.path.join(POSTGRES_DIR, "server.log")

def download_file(url, dest_path):
    print(f"Downloading PostgreSQL from {url}...")
    response = requests.get(url, stream=True)
    total_size = int(response.headers.get('content-length', 0))
    
    with open(dest_path, 'wb') as file:
        downloaded = 0
        for data in response.iter_content(chunk_size=1024*1024):
            file.write(data)
            downloaded += len(data)
            if total_size > 0:
                percent = (downloaded / total_size) * 100
                print(f"\rProgress: {percent:.2f}% ({downloaded}/{total_size} bytes)", end="", flush=True)
    print("\nDownload complete.")

def extract_zip(zip_path, extract_to):
    print(f"Extracting {zip_path} to {extract_to}...")
    with zipfile.ZipFile(zip_path, 'r') as zip_ref:
        zip_ref.extractall(extract_to)
    print("Extraction complete.")

def run_cmd(args, shell=False):
    print(f"Running command: {' '.join(args)}")
    result = subprocess.run(args, shell=shell, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"Error executing command: {result.stderr}")
        return False, result.stdout, result.stderr
    return True, result.stdout, result.stderr

def setup_postgres():
    os.makedirs(os.path.dirname(ZIP_PATH), exist_ok=True)
    
    # 1. Download if not already extracted
    if not os.path.exists(POSTGRES_DIR):
        if not os.path.exists(ZIP_PATH):
            download_file(DOWNLOAD_URL, ZIP_PATH)
        extract_zip(ZIP_PATH, WORKSPACE_DIR)
        
        # Clean up the zip file to save space
        if os.path.exists(ZIP_PATH):
            os.remove(ZIP_PATH)
            print("Cleaned up download ZIP file.")
    else:
        print("PostgreSQL binaries already exist in workspace.")

    # Paths to bin files
    initdb_path = os.path.join(POSTGRES_DIR, "bin", "initdb.exe")
    pg_ctl_path = os.path.join(POSTGRES_DIR, "bin", "pg_ctl.exe")
    createdb_path = os.path.join(POSTGRES_DIR, "bin", "createdb.exe")
    psql_path = os.path.join(POSTGRES_DIR, "bin", "psql.exe")

    # 2. Initialize database if data folder doesn't exist
    if not os.path.exists(DATA_DIR):
        print("Initializing PostgreSQL database cluster...")
        # Locale C and UTF8 encoding to avoid Windows locale mismatch warnings
        success, stdout, stderr = run_cmd([initdb_path, "-D", DATA_DIR, "-U", DB_USER, "--locale=C", "--encoding=UTF8"])
        if not success:
            print("Failed to initialize database cluster.")
            return False
    else:
        print("Database cluster already initialized.")

    # 3. Start PostgreSQL
    print("Starting PostgreSQL server...")
    # Check if server is already running
    status_success, status_stdout, _ = run_cmd([pg_ctl_path, "-D", DATA_DIR, "status"])
    if "server is running" in status_stdout:
        print("PostgreSQL is already running.")
    else:
        # Start server on custom port
        start_cmd = [pg_ctl_path, "-D", DATA_DIR, "-l", LOG_FILE, "-o", f"-p {DB_PORT}", "start"]
        success, stdout, stderr = run_cmd(start_cmd)
        if not success:
            print("Failed to start PostgreSQL server.")
            return False
        print("PostgreSQL server started successfully.")
        # Wait a bit for server to spin up
        time.sleep(3)

    # 4. Create database supply_chain_db if it doesn't exist
    print(f"Creating database '{DB_NAME}' if it does not exist...")
    # We can check if it exists or run createdb. If it exists, createdb will return error (database already exists) which we can handle
    success, stdout, stderr = run_cmd([createdb_path, "-p", str(DB_PORT), "-U", DB_USER, DB_NAME])
    if success:
        print(f"Database '{DB_NAME}' created successfully.")
    else:
        if "already exists" in stderr or "already exists" in stdout:
            print(f"Database '{DB_NAME}' already exists.")
        else:
            print(f"Failed to create database: {stderr}")
            return False
            
    print("\nPortable PostgreSQL Setup completed successfully!")
    print(f"PostgreSQL Port: {DB_PORT}")
    print(f"PostgreSQL User: {DB_USER}")
    print(f"PostgreSQL Database: {DB_NAME}")
    return True

if __name__ == "__main__":
    if not setup_postgres():
        sys.exit(1)
