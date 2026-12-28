import pytest

from maven_market.jobs.setup import read_region_mapping


def test_region_mapping_rejects_unknown_regions(tmp_path):
    path = tmp_path / "mapping.csv"
    path.write_text("user_email,data_region\nA@x.com,EU\n")
    assert read_region_mapping(path, ["EU"]) == [("a@x.com", "EU")]
    with pytest.raises(ValueError):
        read_region_mapping(path, ["NA"])
