"""Run the Databricks notebooks on local Spark and Delta, at no cost.

python run_local.py                          full pipeline, writes .local/evidence.md
python run_local.py --no-evidence symbols=AAPL,BAD   override any job_driver parameter
"""

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
NOTEBOOKS = ROOT / "src/pipelines/finance_bars"
LOCAL = Path(os.environ.get("MEDALLION_LOCAL_DIR", ROOT / ".local"))


class NotebookExit(BaseException):
    """Ends a notebook early, like dbutils.notebook.exit."""


class Widgets:
    def __init__(self, arguments):
        self.values = dict(arguments)

    def text(self, name, default, label=None):
        self.values.setdefault(name, default)

    def dropdown(self, name, default, choices, label=None):
        self.text(name, default)

    def get(self, name):
        return self.values[name]


class Notebook:
    def __init__(self, spark):
        self.spark = spark

    def exit(self, value):
        raise NotebookExit(value)

    def run(self, name, timeout_seconds, arguments=None):
        print(f"\n=== {name} ===", flush=True)
        path = NOTEBOOKS / f"{name}.py"
        dbutils = type("DBUtils", (), {})()
        dbutils.notebook, dbutils.widgets = self, Widgets(arguments or {})
        scope = {"__name__": "__main__", "spark": self.spark, "dbutils": dbutils,
                 "display": lambda df: df.show(10, truncate=False)}
        try:
            exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), scope)
        except NotebookExit as done:
            return str(done)


def start_spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    LOCAL.mkdir(exist_ok=True)
    builder = (
        SparkSession.builder.master("local[4]").appName("finance_bars")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(LOCAL / "warehouse"))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={LOCAL / 'metastore'}")
        .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")  # default 50 is slow for tiny tables
        .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main():
    arguments = [a for a in sys.argv[1:] if a != "--no-evidence"]
    overrides = dict(a.split("=", 1) for a in arguments)
    os.environ["MEDALLION_LOCAL"] = "1"
    sys.path.insert(0, str(NOTEBOOKS))
    spark = start_spark()
    try:
        report = Notebook(spark).run("job_driver", 0, overrides)
    finally:
        spark.stop()
    source = "saved Yahoo download" if overrides.get("snapshot_file") else "live Yahoo fetch"
    if "--no-evidence" not in sys.argv:
        (LOCAL / "evidence.md").write_text(
            f"# Evidence: {source}, local Spark\n\nProduced by `run_local.py` with a {source} on local "
            "Spark and Delta Lake, not on Databricks. `spark_catalog` is the local catalog, not Unity "
            "Catalog.\n\n"
            + report.rstrip() + "\n", encoding="utf-8")
        print(f"Wrote {LOCAL / 'evidence.md'}")


if __name__ == "__main__":
    main()
