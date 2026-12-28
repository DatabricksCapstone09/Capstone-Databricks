"""Change some customers in MongoDB, so the next job run creates real history (SCD Type 2).

Each chosen customer moves to a new address and gets another member card.
Running load_master_to_mongo.py again restores the original values.
"""
import argparse
import json
import os
import random
from pathlib import Path

BASE = Path(__file__).resolve().parent


def plan_changes(customers, settings):
    """Pick customers and return (customer_id, changed fields)."""
    rng = random.Random(settings["seed"])
    chosen = rng.sample(sorted(customers, key=lambda c: c["customer_id"]), settings["count"])
    changes = []
    for customer in chosen:
        cards = [card for card in settings["member_cards"] if card != customer["member_card"]]
        fields = {"customer_address": f"{rng.randint(1, 9999)} New Street", "member_card": rng.choice(cards)}
        changes.append((customer["customer_id"], fields))
    return changes


def main():
    from dotenv import load_dotenv
    from pymongo import MongoClient

    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="show the changes without saving them")
    args = parser.parse_args()

    config = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    load_dotenv(BASE / ".env")
    uri = os.getenv("MONGO_URI")
    if not uri:
        raise SystemExit("MONGO_URI is missing. Add it to the .env file.")

    with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
        collection = client[config["mongo"]["database"]]["customers"]
        customers = list(collection.find({}, {"_id": 0, "customer_id": 1, "member_card": 1}))
        for customer_id, fields in plan_changes(customers, config["customer_changes"]):
            print(customer_id, fields)
            if not args.dry_run:
                collection.update_one({"customer_id": customer_id}, {"$set": fields})


if __name__ == "__main__":
    main()
