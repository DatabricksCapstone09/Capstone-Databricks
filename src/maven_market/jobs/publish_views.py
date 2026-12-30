"""Job task: create the platinum (semantic) metric views and the platform health views."""
from maven_market.jobs.common import start
from maven_market.sql_files import run_folder


def main():
    job = start("publish_views")
    with job.audit as audit:
        for folder in ("semantic", "platform"):
            run_folder(job.spark, job.project / "sql" / folder, job.names, audit)


if __name__ == "__main__":
    main()
