import generate_store_targets as targets
import pandas as pd

CONFIG = {"target_year": 1998, "round_to": 10, "growth_goal_percent": {"Supermarket": 8, "Small Grocery": 5}}


def test_targets_grow_from_own_sales_or_from_the_store_type():
    stores = pd.DataFrame({"store_id": [1, 2, 3], "store_type": ["Supermarket", "Supermarket", "Small Grocery"]})
    last_year = pd.DataFrame([(s, m, r) for m in range(1, 13) for s, r in ((1, 1000.0), (3, 200.0))],
                             columns=["store_id", "month", "revenue"])
    plan = targets.build_targets(last_year, stores, CONFIG)
    january = plan[plan["month_start"] == "1998-01-01"].set_index("store_id")
    assert len(plan) == 36
    assert january["sales_target"].to_dict() == {1: 1080, 2: 1080, 3: 210}
    assert january["target_basis"].to_dict() == {
        1: "own sales last year", 2: "average of store type", 3: "own sales last year"}
