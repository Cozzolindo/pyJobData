import hashlib
from datetime import datetime
from zoneinfo import ZoneInfo
import json

def hash_data(data):
    return hashlib.md5(json.dumps(data, sort_keys=True).encode()).hexdigest()

def generate_filename(base_path):
    ingestion_ts = datetime.now(ZoneInfo("America/Sao_Paulo"))
    filename = f"{ingestion_ts.strftime('%H:%M:%S')}_jobs.json"
    return base_path/filename