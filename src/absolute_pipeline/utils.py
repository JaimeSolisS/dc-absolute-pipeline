import hashlib
import json


def calculate_record_hash(record: dict) -> str:
    serialized = json.dumps(record, sort_keys=True)

    encoded = serialized.encode("utf-8")

    record_hash = hashlib.sha256(encoded).hexdigest()

    return record_hash

def create_batches(
    records: list[dict],
    batch_size: int = 20
) -> list[list[dict]]:
    
    if batch_size <= 0:
        raise ValueError("batch_size must be a positive number") 

    batches = []

    for index in range(0,len(records),batch_size): 
        batch = records[index:index+batch_size]
        batches.append(batch)

    return batches
