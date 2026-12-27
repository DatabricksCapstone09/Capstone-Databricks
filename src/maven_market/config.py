"""Load the JSON config and turn logical names into catalog.schema.table names."""
import json
from pathlib import Path


def load_config(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


class Names:
    """Resolves names from the config, so no code hardcodes a location.

    names.gold("fact_sales") -> maven_market_uc.gold.fact_sales
    With schema_prefix "<name>_" -> maven_market_dev.<name>_gold.fact_sales

    The central log tables never get the prefix, so all developers write to the same tables:
    names.audit("audit_logs") -> maven_market_dev.audit.audit_logs
    """

    def __init__(self, config, catalog, schema_prefix=""):
        self.config = config
        self.catalog = catalog
        self.schema_prefix = schema_prefix or ""

    def schema_name(self, layer):
        return f"{self.schema_prefix}{self.config['schemas'][layer]}"

    def schema(self, layer):
        return f"{self.catalog}.{self.schema_name(layer)}"

    @property
    def central_audit_schema(self):
        return f"{self.catalog}.{self.config['schemas']['audit']}"

    def table(self, layer, key):
        central = layer == "audit" and key in self.config["central_log_tables"]
        schema = self.central_audit_schema if central else self.schema(layer)
        return f"{schema}.{self.config['tables'][layer][key]}"

    def bronze(self, key):
        return self.table("bronze", key)

    def silver(self, key):
        return self.table("silver", key)

    def gold(self, key):
        return self.table("gold", key)

    def audit(self, key):
        return self.table("audit", key)


def pipeline_settings(spark):
    """Config and names for the pipeline files, from the pipeline's configuration block."""
    config = load_config(spark.conf.get("maven.config_path"))
    names = Names(config, spark.conf.get("maven.catalog"), spark.conf.get("maven.schema_prefix", ""))
    return config, names
