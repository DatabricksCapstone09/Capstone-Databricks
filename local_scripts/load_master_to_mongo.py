"""Load customer and product master CSVs into MongoDB Atlas.

Safe to re-run: documents are matched on their ID and replaced, not duplicated.
Use --dry-run to preview documents without connecting.
"""
import argparse
import json
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient, ReplaceOne

BASE = Path(__file__).resolve().parent


def to_documents(path, spec):
    """Turn CSV rows into dictionaries with correct types and real nulls."""
    frame = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    documents = []
    for row in frame.to_dict(orient="records"):
        doc = {}
        for field, value in row.items():
            value = value.strip()
            if value == "":
                doc[field] = None
            elif field in spec["int_fields"]:
                doc[field] = int(value)
            elif field in spec["float_fields"]:
                doc[field] = float(value)
            else:
                doc[field] = value  # codes and dates stay as source text
        documents.append(doc)

    ids = [d[spec["key"]] for d in documents]
    if None in ids or len(ids) != len(set(ids)):
        raise ValueError(f"{path.name}: {spec['key']} has blanks or duplicates")
    return documents


def upload(collection, documents, key, batch_size):
    collection.create_index(key, unique=True)
    for start in range(0, len(documents), batch_size):
        batch = documents[start:start + batch_size]
        collection.bulk_write(
            [ReplaceOne({key: d[key]}, d, upsert=True) for d in batch],
            ordered=False,
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    config = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    cfg = config["mongo"]
    data_dir = BASE / config["data_dir"]

    data = {
        name: to_documents(data_dir / spec["file"], spec)
        for name, spec in cfg["collections"].items()
    }

    if args.dry_run:
        for name, documents in data.items():
            print(f"{name}: {len(documents):,} documents. First one:")
            print(json.dumps(documents[0], indent=2))
        return

    load_dotenv(BASE / ".env")
    uri = os.getenv("MONGO_URI")
    if not uri:
        raise SystemExit("MONGO_URI is missing. Add it to the .env file.")

    with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
        client.admin.command("ping")  # fail early if access or password is wrong
        db = client[cfg["database"]]
        for name, documents in data.items():
            key = cfg["collections"][name]["key"]
            upload(db[name], documents, key, cfg["batch_size"])
            total = db[name].count_documents({})
            print(f"{name}: sent {len(documents):,}, collection now has {total:,}")


if __name__ == "__main__":
    main()
