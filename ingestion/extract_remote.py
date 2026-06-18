import requests
import json
from datetime import datetime
import os

URL = "https://remotive.com/api/remote-jobs"

def extract_jobs():
    response = requests.get(URL)

    data = response.json()

    jobs = data["jobs"]

    today = datetime.now().strftime("%Y-%m-%d")

    os.makedirs(f"../data/raw/{today}", exist_ok=True)

    with open(f"../data/raw/{today}/jobs.json", "w") as f:
        json.dump(jobs, f, indent=2)

if __name__ == "__main__":
    extract_jobs()
