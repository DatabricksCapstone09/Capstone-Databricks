import json

import simulate_customer_changes


def test_simulated_changes_always_change_the_card(project):
    settings = json.loads((project / "local_scripts" / "config.json").read_text())["customer_changes"]
    customers = [{"customer_id": i, "member_card": "Bronze"} for i in range(100)]
    changes = simulate_customer_changes.plan_changes(customers, settings)
    assert len({customer_id for customer_id, _ in changes}) == settings["count"]
    assert all(fields["member_card"] != "Bronze" for _, fields in changes)
