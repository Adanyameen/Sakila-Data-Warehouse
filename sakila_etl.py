"""
Sakila Data Warehouse ETL + Charts (Pandas / SQLAlchemy)

This script follows the Chapter 4 workflow:
1. Extract data from MySQL into Pandas DataFrames with pd.read_sql().
2. Inspect and transform DataFrames (clean text, remove duplicates,
   derive date keys, calculate rental duration, and map surrogate keys).
3. Load new rows into the existing dimensional tables with DataFrame.to_sql().
4. Create charts with Pandas DataFrame.plot() / Series.plot().

Install the required packages in Command Prompt:
    python -m pip install pandas sqlalchemy pymysql matplotlib

Requirements before running:
- MySQL Server must be running.
- The source Sakila database must be imported as `sakila`.
- The target database `sakila_dw` and its seven tables must exist.
  (They were created in MySQL Workbench in this project.)
- Run:
    python sakila_etl.py

The program asks for the MySQL password. It does not save the password.
It only appends records that are not already in the target tables.
"""

from getpass import getpass
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ----------------------------- Connection setup -----------------------------

HOST = "localhost"
PORT = 3306
USER = "root"
SOURCE_DB = "sakila"
TARGET_DB = "sakila_dw"

OUTPUT_DIR = Path("charts")
OUTPUT_DIR.mkdir(exist_ok=True)


def make_engine(database_name, password):
    """Create a SQLAlchemy connection to a MySQL database."""
    connection_url = URL.create(
        drivername="mysql+pymysql",
        username=USER,
        password=password,
        host=HOST,
        port=PORT,
        database=database_name,
    )
    return create_engine(connection_url)


# ----------------------------- Create DW tables -----------------------------

def create_target_tables(password):
    """Create the DW schema and tables if they do not already exist."""
    server_url = URL.create(
        drivername="mysql+pymysql",
        username=USER,
        password=password,
        host=HOST,
        port=PORT,
    )
    server_engine = create_engine(server_url)

    ddl_statements = [
        f"CREATE DATABASE IF NOT EXISTS `{TARGET_DB}`",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Dim_Customer` (
            customer_key INT AUTO_INCREMENT PRIMARY KEY,
            customer_id INT NOT NULL UNIQUE,
            first_name VARCHAR(50),
            last_name VARCHAR(50),
            email VARCHAR(100),
            active TINYINT
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Dim_Film` (
            film_key INT AUTO_INCREMENT PRIMARY KEY,
            film_id INT NOT NULL UNIQUE,
            title VARCHAR(255),
            release_year YEAR,
            rating VARCHAR(10),
            rental_rate DECIMAL(5,2)
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Dim_Store` (
            store_key INT AUTO_INCREMENT PRIMARY KEY,
            store_id INT NOT NULL UNIQUE
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Dim_Staff` (
            staff_key INT AUTO_INCREMENT PRIMARY KEY,
            staff_id INT NOT NULL UNIQUE,
            first_name VARCHAR(50),
            last_name VARCHAR(50)
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Dim_Date` (
            date_key INT PRIMARY KEY,
            full_date DATE NOT NULL,
            day_number INT,
            month_number INT,
            month_name VARCHAR(20),
            quarter_number INT,
            year_number INT
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Fact_Rental` (
            rental_id INT PRIMARY KEY,
            customer_key INT NOT NULL,
            film_key INT NOT NULL,
            store_key INT NOT NULL,
            staff_key INT NOT NULL,
            rental_date_key INT NOT NULL,
            return_date_key INT NULL,
            rental_count INT DEFAULT 1,
            rental_duration_days INT NULL,
            FOREIGN KEY (customer_key)
                REFERENCES `{TARGET_DB}`.`Dim_Customer`(customer_key),
            FOREIGN KEY (film_key)
                REFERENCES `{TARGET_DB}`.`Dim_Film`(film_key),
            FOREIGN KEY (store_key)
                REFERENCES `{TARGET_DB}`.`Dim_Store`(store_key),
            FOREIGN KEY (staff_key)
                REFERENCES `{TARGET_DB}`.`Dim_Staff`(staff_key),
            FOREIGN KEY (rental_date_key)
                REFERENCES `{TARGET_DB}`.`Dim_Date`(date_key),
            FOREIGN KEY (return_date_key)
                REFERENCES `{TARGET_DB}`.`Dim_Date`(date_key)
        ) ENGINE=InnoDB""",
        f"""CREATE TABLE IF NOT EXISTS `{TARGET_DB}`.`Fact_Payment` (
            payment_id INT PRIMARY KEY,
            customer_key INT NOT NULL,
            staff_key INT NOT NULL,
            payment_date_key INT NOT NULL,
            amount DECIMAL(7,2) NOT NULL,
            payment_count INT DEFAULT 1,
            FOREIGN KEY (customer_key)
                REFERENCES `{TARGET_DB}`.`Dim_Customer`(customer_key),
            FOREIGN KEY (staff_key)
                REFERENCES `{TARGET_DB}`.`Dim_Staff`(staff_key),
            FOREIGN KEY (payment_date_key)
                REFERENCES `{TARGET_DB}`.`Dim_Date`(date_key)
        ) ENGINE=InnoDB""",
    ]

    with server_engine.begin() as connection:
        for statement in ddl_statements:
            connection.exec_driver_sql(statement)

    server_engine.dispose()


# ------------------------------ Extract phase -------------------------------

def extract_data(source_engine):
    """Extract source tables into Pandas DataFrames."""
    print("\nEXTRACT: reading Sakila tables into Pandas DataFrames...")

    customer = pd.read_sql(
        text("SELECT customer_id, first_name, last_name, email, active FROM customer"),
        source_engine,
    )
    film = pd.read_sql(
        text("SELECT film_id, title, release_year, rating, rental_rate FROM film"),
        source_engine,
    )
    store = pd.read_sql(
        text("SELECT store_id FROM store"),
        source_engine,
    )
    staff = pd.read_sql(
        text("SELECT staff_id, first_name, last_name FROM staff"),
        source_engine,
    )
    rental = pd.read_sql(
        text("""SELECT rental_id, rental_date, return_date, customer_id,
                       inventory_id, staff_id
                FROM rental"""),
        source_engine,
    )
    inventory = pd.read_sql(
        text("SELECT inventory_id, film_id, store_id FROM inventory"),
        source_engine,
    )
    payment = pd.read_sql(
        text("""SELECT payment_id, customer_id, staff_id, payment_date, amount
                FROM payment"""),
        source_engine,
    )

    # Basic DataFrame inspection, as shown in Chapter 4.
    print("Customer rows/columns:", customer.shape)
    print("Film rows/columns:", film.shape)
    print("Rental rows/columns:", rental.shape)
    print("Payment rows/columns:", payment.shape)
    print("\nSample customer records:")
    print(customer.head())

    return customer, film, store, staff, rental, inventory, payment


# ---------------------------- Transform phase -------------------------------

def clean_dimensions(customer, film, store, staff):
    """Clean text and remove duplicate dimension business keys."""
    customer = customer.drop_duplicates(subset=["customer_id"], keep="first").copy()
    film = film.drop_duplicates(subset=["film_id"], keep="first").copy()
    store = store.drop_duplicates(subset=["store_id"], keep="first").copy()
    staff = staff.drop_duplicates(subset=["staff_id"], keep="first").copy()

    for column in ["first_name", "last_name", "email"]:
        customer[column] = customer[column].fillna("").astype(str).str.strip()

    film["title"] = film["title"].fillna("").astype(str).str.strip()
    film["rating"] = film["rating"].fillna("").astype(str).str.strip()

    for column in ["first_name", "last_name"]:
        staff[column] = staff[column].fillna("").astype(str).str.strip()

    return customer, film, store, staff


def make_date_dimension(rental, payment):
    """Create distinct calendar dates from rental, return and payment dates."""
    all_dates = pd.concat(
        [
            rental["rental_date"],
            rental["return_date"],
            payment["payment_date"],
        ],
        ignore_index=True,
    )

    all_dates = pd.to_datetime(all_dates, errors="coerce").dropna()
    all_dates = all_dates.dt.normalize().drop_duplicates().sort_values()

    date_dim = pd.DataFrame({"full_date": all_dates})
    date_dim["date_key"] = date_dim["full_date"].dt.strftime("%Y%m%d").astype(int)
    date_dim["day_number"] = date_dim["full_date"].dt.day
    date_dim["month_number"] = date_dim["full_date"].dt.month
    date_dim["month_name"] = date_dim["full_date"].dt.strftime("%B")
    date_dim["quarter_number"] = date_dim["full_date"].dt.quarter
    date_dim["year_number"] = date_dim["full_date"].dt.year
    date_dim["full_date"] = date_dim["full_date"].dt.date

    return date_dim[
        [
            "date_key", "full_date", "day_number", "month_number",
            "month_name", "quarter_number", "year_number",
        ]
    ]


# ------------------------------- Load phase ---------------------------------

def load_new_dimension_rows(dataframe, table_name, key_column, target_engine):
    """Append only dimension rows whose source business key is not loaded."""
    existing = pd.read_sql(
        text(f"SELECT `{key_column}` FROM `{TARGET_DB}`.`{table_name}`"),
        target_engine,
    )
    new_rows = dataframe.loc[
        ~dataframe[key_column].isin(existing[key_column])
    ].copy()

    if not new_rows.empty:
        new_rows.to_sql(
            name=table_name,
            con=target_engine,
            if_exists="append",
            index=False,
        )

    print(f"{table_name}: {len(new_rows)} new rows loaded.")


def load_date_rows(date_dim, target_engine):
    """Append date rows that are not already in Dim_Date."""
    existing = pd.read_sql(
        text(f"SELECT date_key FROM `{TARGET_DB}`.`Dim_Date`"),
        target_engine,
    )
    new_rows = date_dim.loc[
        ~date_dim["date_key"].isin(existing["date_key"])
    ].copy()

    if not new_rows.empty:
        new_rows.to_sql(
            name="Dim_Date",
            con=target_engine,
            if_exists="append",
            index=False,
        )

    print(f"Dim_Date: {len(new_rows)} new rows loaded.")


def load_fact_tables(rental, inventory, payment, target_engine):
    """Join source transactions to dimension keys and load both fact tables."""
    customer_keys = pd.read_sql(
        text(f"SELECT customer_id, customer_key FROM `{TARGET_DB}`.`Dim_Customer`"),
        target_engine,
    )
    film_keys = pd.read_sql(
        text(f"SELECT film_id, film_key FROM `{TARGET_DB}`.`Dim_Film`"),
        target_engine,
    )
    store_keys = pd.read_sql(
        text(f"SELECT store_id, store_key FROM `{TARGET_DB}`.`Dim_Store`"),
        target_engine,
    )
    staff_keys = pd.read_sql(
        text(f"SELECT staff_id, staff_key FROM `{TARGET_DB}`.`Dim_Staff`"),
        target_engine,
    )
    date_keys = pd.read_sql(
        text(f"SELECT full_date, date_key FROM `{TARGET_DB}`.`Dim_Date`"),
        target_engine,
    )

    date_keys["full_date"] = pd.to_datetime(date_keys["full_date"]).dt.date
    date_lookup = dict(zip(date_keys["full_date"], date_keys["date_key"]))

    # Build Fact_Rental from rental + inventory, then attach surrogate keys.
    rental_fact = rental.merge(inventory, on="inventory_id", how="inner")
    rental_fact = rental_fact.merge(customer_keys, on="customer_id", how="left")
    rental_fact = rental_fact.merge(film_keys, on="film_id", how="left")
    rental_fact = rental_fact.merge(store_keys, on="store_id", how="left")
    rental_fact = rental_fact.merge(staff_keys, on="staff_id", how="left")

    rental_fact["rental_date"] = pd.to_datetime(
        rental_fact["rental_date"], errors="coerce"
    )
    rental_fact["return_date"] = pd.to_datetime(
        rental_fact["return_date"], errors="coerce"
    )

    # Data quality: reject a completed rental whose return date precedes its rental date.
    invalid_return = (
        rental_fact["return_date"].notna()
        & rental_fact["rental_date"].notna()
        & (rental_fact["return_date"] < rental_fact["rental_date"])
    )
    if invalid_return.any():
        print(f"Warning: skipped {int(invalid_return.sum())} rentals with return dates before rental dates.")
        rental_fact = rental_fact.loc[~invalid_return].copy()

    rental_fact["rental_date_key"] = rental_fact["rental_date"].dt.date.map(date_lookup)
    rental_fact["return_date_key"] = rental_fact["return_date"].dt.date.map(date_lookup)
    rental_fact["rental_duration_days"] = (
        rental_fact["return_date"] - rental_fact["rental_date"]
    ).dt.days
    rental_fact["rental_count"] = 1

    # A NULL return date is valid for a rental that is still open.
    rental_fact = rental_fact.dropna(
        subset=[
            "customer_key", "film_key", "store_key", "staff_key",
            "rental_date_key",
        ]
    )

    rental_columns = [
        "rental_id", "customer_key", "film_key", "store_key", "staff_key",
        "rental_date_key", "return_date_key", "rental_count",
        "rental_duration_days",
    ]
    rental_fact = rental_fact[rental_columns].copy()

    # Convert optional values to Python None so SQL stores NULL.
    for column in ["return_date_key", "rental_duration_days"]:
        rental_fact[column] = rental_fact[column].astype(object)
        rental_fact.loc[pd.isna(rental_fact[column]), column] = None

    existing_rentals = pd.read_sql(
        text(f"SELECT rental_id FROM `{TARGET_DB}`.`Fact_Rental`"),
        target_engine,
    )
    rental_fact = rental_fact.loc[
        ~rental_fact["rental_id"].isin(existing_rentals["rental_id"])
    ].copy()

    if not rental_fact.empty:
        rental_fact.to_sql(
            name="Fact_Rental",
            con=target_engine,
            if_exists="append",
            index=False,
        )
    print(f"Fact_Rental: {len(rental_fact)} new rows loaded.")

    # Build Fact_Payment and attach customer, staff and payment date keys.
    payment_fact = payment.merge(customer_keys, on="customer_id", how="left")
    payment_fact = payment_fact.merge(staff_keys, on="staff_id", how="left")
    payment_fact["payment_date"] = pd.to_datetime(
        payment_fact["payment_date"], errors="coerce"
    )
    payment_fact["payment_date_key"] = (
        payment_fact["payment_date"].dt.date.map(date_lookup)
    )
    payment_fact["amount"] = pd.to_numeric(
        payment_fact["amount"], errors="coerce"
    )
    payment_fact["payment_count"] = 1

    payment_fact = payment_fact.dropna(
        subset=["customer_key", "staff_key", "payment_date_key", "amount"]
    )
    payment_fact = payment_fact.loc[payment_fact["amount"] >= 0]

    payment_fact = payment_fact[
        [
            "payment_id", "customer_key", "staff_key",
            "payment_date_key", "amount", "payment_count",
        ]
    ].copy()

    existing_payments = pd.read_sql(
        text(f"SELECT payment_id FROM `{TARGET_DB}`.`Fact_Payment`"),
        target_engine,
    )
    payment_fact = payment_fact.loc[
        ~payment_fact["payment_id"].isin(existing_payments["payment_id"])
    ].copy()

    if not payment_fact.empty:
        payment_fact.to_sql(
            name="Fact_Payment",
            con=target_engine,
            if_exists="append",
            index=False,
        )
    print(f"Fact_Payment: {len(payment_fact)} new rows loaded.")


# --------------------------- Validation and charts ---------------------------

def show_validation(target_engine):
    """Display the row count of every DW table."""
    print("\nDATA IN THE DATA WAREHOUSE - ROW COUNTS")
    tables = [
        "Dim_Customer", "Dim_Film", "Dim_Store", "Dim_Staff",
        "Dim_Date", "Fact_Rental", "Fact_Payment",
    ]

    for table in tables:
        result = pd.read_sql(
            text(f"SELECT COUNT(*) AS total_rows FROM `{TARGET_DB}`.`{table}`"),
            target_engine,
        )
        print(f"{table}: {int(result.loc[0, 'total_rows'])}")


def create_charts(target_engine):
    """Create visualizations using Pandas plot(), as shown in Chapter 4."""
    print("\nCreating charts with Pandas plot()...")

    # 1. Line plot: revenue trend over time.
    monthly_revenue = pd.read_sql(
        text(f"""
            SELECT d.year_number, d.month_number, d.month_name,
                   SUM(p.amount) AS total_revenue
            FROM `{TARGET_DB}`.`Fact_Payment` p
            JOIN `{TARGET_DB}`.`Dim_Date` d
              ON p.payment_date_key = d.date_key
            GROUP BY d.year_number, d.month_number, d.month_name
            ORDER BY d.year_number, d.month_number
        """),
        target_engine,
    )

    if not monthly_revenue.empty:
        # Keep actual dates on the x-axis so gaps between returned months remain visible.
        monthly_revenue["month_date"] = pd.to_datetime(
            monthly_revenue["year_number"].astype(str)
            + "-"
            + monthly_revenue["month_number"].astype(str)
            + "-01"
        )

        ax = monthly_revenue.plot(
            x="month_date",
            y="total_revenue",
            kind="line",
            marker="o",
            title="Monthly Revenue",
        )
        ax.set_xlabel("Month")
        ax.set_ylabel("Total Revenue")
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
        plt.xticks(rotation=35, ha="right")
        plt.tight_layout()
        plt.savefig(OUTPUT_DIR / "monthly_revenue_line.png", dpi=180)
        plt.close()

    # 2. Bar chart: compare film rental counts.
    top_films = pd.read_sql(
        text(f"""
            SELECT f.title, COUNT(*) AS rental_count
            FROM `{TARGET_DB}`.`Fact_Rental` r
            JOIN `{TARGET_DB}`.`Dim_Film` f
              ON r.film_key = f.film_key
            GROUP BY f.title
            ORDER BY rental_count DESC
            LIMIT 10
        """),
        target_engine,
    )

    if not top_films.empty:
        ax = top_films.plot(
            x="title",
            y="rental_count",
            kind="bar",
            legend=False,
            title="Top 10 Most Rented Films",
        )
        ax.set_xlabel("Film")
        ax.set_ylabel("Number of Rentals")
        plt.xticks(rotation=45, ha="right")
        plt.tight_layout()
        plt.savefig(OUTPUT_DIR / "top_10_films_bar.png", dpi=180)
        plt.close()

    # 3. Pie chart: share of rentals by store.
    store_rentals = pd.read_sql(
        text(f"""
            SELECT s.store_id, COUNT(*) AS total_rentals
            FROM `{TARGET_DB}`.`Fact_Rental` r
            JOIN `{TARGET_DB}`.`Dim_Store` s
              ON r.store_key = s.store_key
            GROUP BY s.store_id
            ORDER BY s.store_id
        """),
        target_engine,
    )

    if not store_rentals.empty:
        store_rentals = store_rentals.set_index("store_id")
        ax = store_rentals["total_rentals"].plot(
            kind="pie",
            autopct="%1.1f%%",
            title="Rental Share by Store",
        )
        ax.set_ylabel("")
        plt.tight_layout()
        plt.savefig(OUTPUT_DIR / "rentals_by_store_pie.png", dpi=180)
        plt.close()

    print(f"Charts saved in: {OUTPUT_DIR.resolve()}")


# -------------------------------- Main ETL -----------------------------------

def main():
    password = getpass("Enter MySQL password: ")

    source_engine = None
    target_engine = None

    try:
        print("\nCreating/checking the target data warehouse...")
        create_target_tables(password)

        source_engine = make_engine(SOURCE_DB, password)
        target_engine = make_engine(TARGET_DB, password)

        # EXTRACT
        data = extract_data(source_engine)
        customer, film, store, staff, rental, inventory, payment = data

        # TRANSFORM
        print("\nTRANSFORM: cleaning DataFrames and removing duplicate keys...")
        customer, film, store, staff = clean_dimensions(
            customer, film, store, staff
        )
        date_dimension = make_date_dimension(rental, payment)

        # LOAD dimensions first.
        print("\nLOAD: appending dimension records...")
        load_new_dimension_rows(
            customer, "Dim_Customer", "customer_id", target_engine
        )
        load_new_dimension_rows(
            film, "Dim_Film", "film_id", target_engine
        )
        load_new_dimension_rows(
            store, "Dim_Store", "store_id", target_engine
        )
        load_new_dimension_rows(
            staff, "Dim_Staff", "staff_id", target_engine
        )
        load_date_rows(date_dimension, target_engine)

        # LOAD fact tables after dimension surrogate keys exist.
        print("\nLOAD: creating and appending fact records...")
        load_fact_tables(rental, inventory, payment, target_engine)

        # VALIDATE and VISUALIZE.
        show_validation(target_engine)
        create_charts(target_engine)

        print("\nETL pipeline finished.")
    finally:
        if source_engine is not None:
            source_engine.dispose()
        if target_engine is not None:
            target_engine.dispose()


if __name__ == "__main__":
    main()
