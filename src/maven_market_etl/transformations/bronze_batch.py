"""Bronze: historical CSV folders from ADLS, loaded with Auto Loader (append-only, all text)."""
from pyspark import pipelines as dp

from maven_market.config import pipeline_settings
from maven_market.transforms.bronze import add_file_metadata

config, names = pipeline_settings(spark)
landing = config["landing"]
base_path = f"abfss://{landing['container']}@{spark.conf.get('maven.storage_account')}.dfs.core.windows.net"


def define_table(dataset):
    """One function per dataset, so the loop never mixes them up."""

    @dp.table(name=names.bronze(dataset["table"]), comment=f"Raw files from landing/{dataset['folder']}")
    def bronze_table():
        files = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", landing["file_format"])
            .option("cloudFiles.inferColumnTypes", "false")
            .option("header", "true")
            .option("pathGlobFilter", landing["file_glob"])
            .load(f"{base_path}/{dataset['folder']}/")
        )
        return add_file_metadata(files, dataset["source"])


for item in landing["datasets"]:
    define_table(item)
