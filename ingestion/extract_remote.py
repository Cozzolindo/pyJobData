import requests
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from functions.utils import hash_data, generate_filename

URL = "https://remotive.com/api/remote-jobs"
PROJECT_ROOT = Path(__file__).resolve().parent.parent

def extract_jobs():
    response = requests.get(URL)
    response.raise_for_status()

    data = response.json()

    jobs = data["jobs"]

    today = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-%d")
    base_path = PROJECT_ROOT/"data"/"raw"/"source"/"remotive"/today

    base_path.mkdir(parents=True, exist_ok=True)

    hash_file = base_path/"hash.txt"
    file_path = generate_filename(base_path)

    if hash_file.exists():
        with open(hash_file, "r") as f:
            existing_hash = f.read()
        if existing_hash == hash_data(jobs):
            print("No new jobs found. Exiting.")
            return None

    with open(file_path, "w") as f:
        json.dump(jobs, f, indent=2)

    with open(hash_file, "w") as f:
            f.write(hash_data(jobs))

    return file_path


if __name__ == "__main__":
    extract_jobs()
