import os
import requests

WORKSPACE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
HADOOP_BIN_DIR = os.path.join(WORKSPACE_DIR, "hadoop", "bin")

WINUTILS_URL = "https://raw.githubusercontent.com/steveloughran/winutils/master/hadoop-3.0.0/bin/winutils.exe"
HADOOP_DLL_URL = "https://raw.githubusercontent.com/steveloughran/winutils/master/hadoop-3.0.0/bin/hadoop.dll"

def download_file(url, dest_path):
    print(f"Downloading {url} to {dest_path}...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    }
    response = requests.get(url, headers=headers, stream=True)
    if response.status_code == 200:
        with open(dest_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        print("Download finished successfully.")
        return True
    else:
        print(f"Failed to download: HTTP {response.status_code}")
        return False

def main():
    os.makedirs(HADOOP_BIN_DIR, exist_ok=True)
    
    winutils_path = os.path.join(HADOOP_BIN_DIR, "winutils.exe")
    hadoop_dll_path = os.path.join(HADOOP_BIN_DIR, "hadoop.dll")
    
    success_winutils = download_file(WINUTILS_URL, winutils_path)
    success_dll = download_file(HADOOP_DLL_URL, hadoop_dll_path)
    
    if success_winutils and success_dll:
        print("\nHadoop Windows binaries successfully downloaded and set up!")
        print(f"HADOOP_HOME: {os.path.join(WORKSPACE_DIR, 'hadoop')}")
    else:
        print("\nFailed to download one or more files.")

if __name__ == "__main__":
    main()
