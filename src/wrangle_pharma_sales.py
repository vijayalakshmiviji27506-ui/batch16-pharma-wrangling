############################################################
# Script Name: wrangle_pharma_sales.py
#
# Objective:
# Automate the wrangling of specialty pharmacy sales data into
# PostgreSQL. Read settings from a config file, read three CSV
# extracts (ERP orders, field sales adjustments, drug pricing
# master), remove duplicates, quarantine invalid rows, apply
# field overrides and pricing rules, calculate revenue and
# revenue tier, build a territory summary, and load three tables
# idempotently: wrangled_specialty_sales,
# quarantine_rejected_orders and territory_performance_summary.
#
# Created by : Vijayalakshmi R
# Created Date: 16/12/26
#
# Modified by:
# Modified date:
#
# Comments:
#
#
############################################################
# Pseudocode:
# START
#
# Step 1:  Import the required Python libraries.
# Step 2:  Read the settings from config/settings.ini.
# Step 3:  Set up logging to the console and a log file.
# Step 4:  Create the PostgreSQL engine and connect to it.
# Step 5:  Run the SQL file to create the three tables.
# Step 6:  Read the three CSV files.
# Step 7:  Remove duplicates and move bad rows to quarantine.
# Step 8:  Add prices and overrides, then calculate revenue
#          and revenue tier.
# Step 9:  Build the territory summary and save all three
#          tables to the database.
# Step 10: Close the database connection and log the
#          completion time.
#
# END

"""Multi-source wrangling pipeline for specialty pharmacy sales.

Reads three CSV extracts, quarantines bad rows, applies field overrides and
pricing rules, and loads three tables. Safe to re-run (idempotent).

Run from the project root:  python src/wrangle_pharma_sales.py

"""

# ---------------------------------------------------------------------------
# Imports (standard library first, then third-party libraries)
# ---------------------------------------------------------------------------
import configparser
import logging
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
# Resolve paths from this file, so the script works from any folder.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"

# Target table names (fixed constants, never user input).
SALES_TABLE = "wrangled_specialty_sales"
QUARANTINE_TABLE = "quarantine_rejected_orders"
SUMMARY_TABLE = "territory_performance_summary"

# Script name is used in the log file name and in the start/end log lines.
SCRIPT_NAME = Path(__file__).name              # wrangle_pharma_sales.py
TIME_FORMAT = "%d/%m/%Y %H:%M:%S"              # example: 15/12/2026 21:14:31

# Columns whose values are upper-cased (identifiers and categories).
UPPERCASE_COLUMNS = (
    "order_id", "hcp_id", "hcp_name", "drug_code",
    "territory", "erp_status", "override_status",
)

logger = logging.getLogger("wrangle_pharma_sales")


# ---------------------------------------------------------------------------
# Part A: configuration, logging and database setup
# ---------------------------------------------------------------------------
def load_config(config_file: Path = CONFIG_FILE) -> configparser.ConfigParser:
    """Read settings.ini, failing loudly if it is missing."""
    config = configparser.ConfigParser(interpolation=None)
    if not config.read(config_file, encoding="utf-8"):
        raise FileNotFoundError(
            f"Missing {config_file}. Copy settings.example.ini to settings.ini."
        )
    return config


def setup_logging(log_file: Path) -> Path:
    """Send log records to the console and to a time-stamped log file.

    The folder comes from settings.ini (log_file). The file name is built as
    <script name>_<date>_<time>.log, so every run gets its own file.
    """
    log_dir = log_file.parent
    log_dir.mkdir(parents=True, exist_ok=True)

    # No ":" in the file name, because Windows does not allow it.
    run_log = log_dir / f"{Path(__file__).stem}_{datetime.now():%Y%m%d_%H%M%S}.log"

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt=TIME_FORMAT,
        handlers=[
            logging.StreamHandler(sys.stdout),               # console
            logging.FileHandler(run_log, encoding="utf-8"),  # log file
        ],
        force=True,
    )
    return run_log


def build_engine(config: configparser.ConfigParser) -> Engine:
    """Create a SQLite or PostgreSQL engine, based on [database] engine."""
    db = config["database"]
    engine_type = db.get("engine", "sqlite").strip().lower()

    if engine_type == "sqlite":
        # Local file database, no server needed.
        db_file = PROJECT_ROOT / "data" / "pharma_ops.db"
        db_file.parent.mkdir(parents=True, exist_ok=True)
        return create_engine(f"sqlite:///{db_file.as_posix()}")

    if engine_type == "postgresql":
        # URL.create safely handles special characters in passwords.
        url = URL.create(
            "postgresql+psycopg2",
            username=db["user"],
            password=db["password"],
            host=db["host"],
            port=db.getint("port"),
            database=db["dbname"],
        )
        return create_engine(url)

    raise ValueError(f"Unsupported database engine: {engine_type!r}")


def create_tables(engine: Engine, sql_file: Path) -> None:
    """Run the schema script so that all target tables exist."""
    script = sql_file.read_text(encoding="utf-8")
    if engine.dialect.name == "sqlite":
        # SQLite has no SERIAL type; INTEGER PRIMARY KEY auto-numbers rows.
        script = script.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY")

    # Drop comment lines, then execute one statement at a time.
    sql = "\n".join(
        line for line in script.splitlines()
        if not line.strip().startswith("--")
    )
    with engine.begin() as conn:
        for statement in filter(str.strip, sql.split(";")):
            conn.execute(text(statement))


# ---------------------------------------------------------------------------
# Part B: ingestion, standardization, deduplication and quarantine
# ---------------------------------------------------------------------------
def standardize(frame: pd.DataFrame) -> pd.DataFrame:
    """Trim all text, upper-case key columns and turn blanks into NaN."""
    frame = frame.copy()
    frame.columns = frame.columns.str.strip().str.lower()

    for column in frame.columns:
        frame[column] = frame[column].str.strip()
        if column in UPPERCASE_COLUMNS:
            frame[column] = frame[column].str.upper()

    # Empty strings become NaN (missing value).
    return frame.replace("", np.nan)


def read_csv(path: Path) -> pd.DataFrame:
    """Read one extract as text (no silent type guessing) and clean it."""
    frame = standardize(pd.read_csv(path, dtype=str))
    logger.info("Read %d rows from %s", len(frame), path.name)
    return frame


def parse_order_dates(values: pd.Series) -> pd.Series:
    """Parse YYYY-MM-DD and DD/MM/YYYY; anything else becomes NaT.

    Each format is parsed explicitly. format='mixed' with dayfirst=True reads
    2026-12-01 as 12 January, which silently corrupts ISO dates.
    """
    iso = pd.to_datetime(values, format="%Y-%m-%d", errors="coerce")
    day_first = pd.to_datetime(values, format="%d/%m/%Y", errors="coerce")
    return iso.fillna(day_first)


def split_quarantine(
    orders: pd.DataFrame, pricing: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Separate valid orders from rejected ones. The first failed rule wins."""
    quantity = pd.to_numeric(orders["vials_qty"], errors="coerce")

    rules = [
        # Rules 1-3 come from the specification.
        (orders["hcp_id"].isna(), "Missing mandatory HCP ID"),
        (quantity.isna() | (quantity <= 0), "Invalid non-positive vial quantity"),
        (~orders["drug_code"].isin(pricing["drug_code"]),
         "Unknown or missing drug code"),
        # Extra safety net: these rows would otherwise crash the database load.
        (orders[["order_id", "hcp_name", "territory"]].isna().any(axis=1)
         | parse_order_dates(orders["order_date"]).isna()
         | (quantity % 1 != 0),
         "Missing or malformed mandatory field"),
    ]
    reasons = pd.Series(
        np.select([mask for mask, _ in rules],
                  [reason for _, reason in rules], default=""),
        index=orders.index,
    )
    rejected = reasons != ""

    # Map rejected rows to the quarantine table columns.
    quarantine = (
        orders.loc[rejected, ["order_id", "hcp_id", "drug_code", "vials_qty"]]
        .add_prefix("raw_")
        .assign(rejection_reason=reasons[rejected])
        .sort_values("raw_order_id")
    )
    return orders.loc[~rejected].copy(), quarantine


# ---------------------------------------------------------------------------
# Part C: enrichment and business rules
# ---------------------------------------------------------------------------
def transform_sales(
    orders: pd.DataFrame,
    pricing: pd.DataFrame,
    adjustments: pd.DataFrame,
    rules: configparser.SectionProxy,
) -> pd.DataFrame:
    """Join sources, apply overrides and compute revenue."""
    # One adjustment per order; the latest one wins.
    adjustments = adjustments.drop_duplicates("order_id", keep="last")

    # validate= stops the run if a duplicate key would multiply order rows.
    sales = orders.merge(pricing, on="drug_code", how="left",
                         validate="many_to_one")
    sales = sales.merge(adjustments, on="order_id", how="left",
                        validate="one_to_one")

    # Field override beats the ERP value; then remove cancelled orders.
    sales["order_status"] = sales["override_status"].combine_first(
        sales["erp_status"])
    sales = sales[sales["order_status"] != "CANCELLED"].copy()

    # Convert text columns to proper types.
    sales["order_date"] = parse_order_dates(sales["order_date"]).dt.date
    sales["vials_qty"] = pd.to_numeric(sales["vials_qty"]).astype(int)
    sales["wac_unit_price"] = pd.to_numeric(sales["wac_unit_price"])
    sales["requires_cold_chain"] = (
        sales["requires_cold_chain"].str.lower() == "true")

    # Rebate priority: override, then ERP, then 0. Kept between 0 and the cap.
    override = pd.to_numeric(sales["override_rebate_pct"], errors="coerce")
    erp = pd.to_numeric(sales["erp_rebate_pct"], errors="coerce")
    sales["applied_rebate_pct"] = (
        override.combine_first(erp)
        .fillna(0.0)
        .clip(lower=0.0, upper=rules.getfloat("max_allowed_rebate_pct"))
    )

    # Money calculations, rounded to 2 decimals.
    sales["gross_amount"] = (
        sales["vials_qty"] * sales["wac_unit_price"]).round(2)
    sales["rebate_amount"] = (
        sales["gross_amount"] * sales["applied_rebate_pct"] / 100.0).round(2)
    sales["cold_chain_fee"] = np.where(
        sales["requires_cold_chain"],
        sales["vials_qty"] * rules.getfloat("cold_chain_surcharge_per_vial"),
        0.0,
    ).round(2)
    sales["final_net_revenue"] = (
        sales["gross_amount"] - sales["rebate_amount"]
        + sales["cold_chain_fee"]
    ).round(2)

    # Revenue tier. Highest tier is checked first.
    revenue = sales["final_net_revenue"]
    sales["revenue_tier"] = np.select(
        [revenue >= rules.getfloat("platinum_order_threshold"),
         revenue >= rules.getfloat("gold_order_threshold")],
        ["PLATINUM", "GOLD"],
        default="STANDARD",
    )

    # Keep only the columns that exist in the target table.
    columns = [
        "order_id", "hcp_id", "hcp_name", "territory", "drug_code",
        "brand_name", "therapeutic_area", "requires_cold_chain", "vials_qty",
        "wac_unit_price", "applied_rebate_pct", "gross_amount",
        "rebate_amount", "cold_chain_fee", "final_net_revenue", "order_date",
        "order_status", "revenue_tier",
    ]
    return sales[columns].sort_values("order_id").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Part D: territory rollup
# ---------------------------------------------------------------------------
def summarize_territories(sales: pd.DataFrame) -> pd.DataFrame:
    """Aggregate billable orders by territory, sorted A to Z."""
    # Helper columns for the conditional counts.
    enriched = sales.assign(
        is_delivered=sales["order_status"] == "DELIVERED",
        cold_vials=np.where(
            sales["requires_cold_chain"], sales["vials_qty"], 0),
    )
    summary = enriched.groupby("territory", as_index=False).agg(
        total_valid_orders=("order_id", "count"),
        delivered_orders=("is_delivered", "sum"),
        total_vials_sold=("vials_qty", "sum"),
        cold_chain_vials=("cold_vials", "sum"),
        total_net_revenue=("final_net_revenue", "sum"),
    )
    summary["total_net_revenue"] = summary["total_net_revenue"].round(2)
    summary["avg_order_revenue"] = (
        summary["total_net_revenue"] / summary["total_valid_orders"]).round(2)
    return summary


# ---------------------------------------------------------------------------
# Part E: idempotent persistence
# ---------------------------------------------------------------------------
def persist(engine: Engine, tables: dict[str, pd.DataFrame]) -> None:
    """Replace table contents in one transaction: all succeed or none do."""
    with engine.begin() as conn:
        # Table names are fixed constants above, never user input.
        if engine.dialect.name == "postgresql":
            # RESTART IDENTITY keeps quarantine_id at 1, 2, 3 on every run.
            conn.execute(text(
                f"TRUNCATE TABLE {', '.join(tables)} RESTART IDENTITY"))
        else:
            for name in tables:
                conn.execute(text(f"DELETE FROM {name}"))

        for name, frame in tables.items():
            frame.to_sql(name=name, con=conn, if_exists="append", index=False)

    # Logged only after the transaction has committed.
    for name, frame in tables.items():
        logger.info("Loaded %d rows into %s", len(frame), name)


# ---------------------------------------------------------------------------
# Pipeline: runs all steps in order and logs step_4 to step_13
# ---------------------------------------------------------------------------
def run_pipeline(config: configparser.ConfigParser) -> None:
    """Run all stages in order, logging each step."""
    paths = config["paths"]
    incoming = PROJECT_ROOT / paths["incoming_dir"]

    # step_4: show the database details (the password is never logged).
    logger.info("step_4: Reading database connection details started.")
    db = config["database"]
    if db.get("engine", "sqlite").strip().lower() == "sqlite":
        logger.info("Database: SQLite file data/pharma_ops.db")
    else:
        logger.info("Database: %s on %s:%s as user %s",
                    db["dbname"], db["host"], db["port"], db["user"])
    logger.info("step_4 completed successfully.")

    # step_5: create the engine.
    logger.info("step_5: Creating the database engine started.")
    engine = build_engine(config)
    logger.info("step_5 completed successfully.")

    try:
        # step_6: open one connection to prove the database is reachable.
        logger.info("step_6: Connecting to the database started.")
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("step_6 completed successfully. "
                    "Database connection established.")

        # step_7: create the three tables if they do not exist.
        sql_file = PROJECT_ROOT / paths["sql_init_file"]
        logger.info("step_7: Executing %s started.", sql_file.name)
        create_tables(engine, sql_file)
        logger.info("Successfully executed SQL script: %s", sql_file.name)
        logger.info("step_7 completed successfully.")

        # step_8: read and clean the three input files.
        logger.info("step_8: Reading the three CSV files started.")
        orders = read_csv(incoming / "erp_pharmacy_orders.csv")
        adjustments = read_csv(incoming / "field_sales_adjustments.csv")
        pricing = read_csv(incoming / "drug_pricing_master.csv")
        logger.info("step_8 completed successfully.")

        # step_9: remove duplicates, then quarantine bad rows.
        logger.info("step_9: Removing duplicates and quarantining "
                    "bad rows started.")
        # Keep the last copy of each order ID. Rows with no ID are not merged
        # together, so that each one reaches quarantine.
        duplicate = (orders["order_id"].notna()
                     & orders.duplicated("order_id", keep="last"))
        orders = orders[~duplicate]
        logger.info("Removed %d duplicate order rows", duplicate.sum())
        valid, quarantine = split_quarantine(orders, pricing)
        logger.info("Valid orders: %d, quarantined: %d",
                    len(valid), len(quarantine))
        logger.info("step_9 completed successfully.")

        # step_10: join prices and overrides, drop cancelled, do the maths.
        logger.info("step_10: Joining prices and overrides and calculating "
                    "revenue started.")
        sales = transform_sales(
            valid, pricing, adjustments, config["business_rules"])
        logger.info("Billable orders after removing cancelled: %d", len(sales))
        logger.info("step_10 completed successfully.")

        # step_11: build the territory summary.
        logger.info("step_11: Building the territory summary started.")
        summary = summarize_territories(sales)
        logger.info("step_11 completed successfully.")

        # step_12: save all three tables in one transaction.
        logger.info("step_12: Saving the tables to the database started.")
        persist(engine, {
            SALES_TABLE: sales,
            QUARANTINE_TABLE: quarantine,
            SUMMARY_TABLE: summary,
        })
        logger.info("step_12 completed successfully.")

    finally:
        # step_13: always release the database connections,
        # even if an earlier step failed.
        logger.info("step_13: Releasing database resources started.")
        engine.dispose()
        logger.info("Database connection resources released.")
        logger.info("step_13 completed successfully.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> int:
    """Entry point. Returns 0 on success and 1 on failure."""
    exit_code = 0
    try:
        # Libraries are imported at the top of the file (step_1).
        config = load_config()                                    # step_2
        setup_logging(PROJECT_ROOT / config["paths"]["log_file"])  # step_3

        # First line of every log file.
        logger.info("%s started at %s", SCRIPT_NAME,
                    datetime.now().strftime(TIME_FORMAT))
        logger.info("step_1: Importing the required Python libraries "
                    "completed.")
        logger.info("step_2: Reading the configuration file completed.")
        logger.info("step_3: Configuring logging completed.")

        run_pipeline(config)
        logger.info("Pipeline completed successfully")
    except Exception:  # Top-level handler: record the full error, then exit.
        logger.exception("Pipeline failed")
        exit_code = 1

    # Last line of every log file (also written when the run fails).
    logger.info("%s completed at %s", SCRIPT_NAME,
                datetime.now().strftime(TIME_FORMAT))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())