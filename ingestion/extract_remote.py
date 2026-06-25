import requests
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from functions.utils import hash_data, generate_filename
import hashlib
import os

URL = "https://remotive.com/api/remote-jobs"

def extract_jobs():
    response = requests.get(URL)

    data = response.json()

    jobs = data["jobs"]

    base_path = Path(f"../data/raw/source/remotive/{datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-%d")}")

    base_path.mkdir(parents=True, exist_ok=True)

    hash_file = base_path/"hash.txt"
    file_path = generate_filename(base_path)

    if hash_file.exists():
        with open(hash_file, "r") as f:
            existing_hash = f.read()
        if existing_hash == hash_data(jobs):
            print("No new jobs found. Exiting.")
            return
    
    with open(file_path, "w") as f:
        json.dump(jobs, f, indent=2)
    
    with open(hash_file, "w") as f:
            f.write(hash_data(jobs))


if __name__ == "__main__":
    extract_jobs()
