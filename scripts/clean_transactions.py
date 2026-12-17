import os
import logging
from io import BytesIO

import boto3
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.types import String, Numeric, Date
from botocore.config import Config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def extract_data():
    logger.info("Reading data from RustFS")

    s3 = boto3.client(
        "s3",
        endpoint_url="http://rustfs:9000",
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"})
    )

    response = s3.get_object(
        Bucket="dataops-bronze",
        Key="raw/dirty_store_transactions.csv"
    )

    df = pd.read_csv(
        BytesIO(response["Body"].read()),
        dtype=str
    )

    logger.info("Raw row count: %s", len(df))

    return df


def clean_data(df):
    initial_count = len(df)

    # Standardize column names
    df.columns = df.columns.str.strip().str.lower()

    # Remove leading and trailing whitespace
    for col in df.columns:
        df[col] = df[col].str.strip()

    # Convert empty strings to missing values
    df = df.replace(r"^\s*$", pd.NA, regex=True)

    # Clean store locations
    df["store_location"] = (
        df["store_location"]
        .str.replace(r"[^a-zA-Z\s]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .str.title()
    )

    # Standardize store IDs and product categories
    df["store_id"] = df["store_id"].str.upper()
    df["product_category"] = df["product_category"].str.title()

    # Remove corrupted characters from product IDs
    df["product_id"] = df["product_id"].str.replace(
        r"\D", "", regex=True
    )

    df["product_id"] = df["product_id"].where(
        df["product_id"].str.fullmatch(r"\d{8}", na=False)
    )

    # Convert currency columns to numeric values
    numeric_columns = ["mrp", "cp", "discount", "sp"]

    for col in numeric_columns:
        df[col] = pd.to_numeric(
            df[col]
            .str.replace("$", "", regex=False)
            .str.replace(",", "", regex=False)
            .str.strip(),
            errors="coerce"
        )

    # Convert date column
    df["date"] = pd.to_datetime(
        df["date"],
        errors="coerce"
    ).dt.date

    # Handle missing and invalid values
    df = df.replace(r"^\s*$", pd.NA, regex=True)

    missing_before = len(df)
    df = df.dropna().copy()

    logger.info(
        "Missing or invalid rows removed: %s",
        missing_before - len(df)
    )

    # Remove negative monetary values
    negative_before = len(df)

    df = df[
        (df[numeric_columns] >= 0).all(axis=1)
    ].copy()

    logger.info(
        "Negative value rows removed: %s",
        negative_before - len(df)
    )

    # Remove duplicate records after standardization
    duplicate_before = len(df)
    df = df.drop_duplicates().reset_index(drop=True)

    logger.info(
        "Duplicate rows removed: %s",
        duplicate_before - len(df)
    )

    # Data quality validation
    assert df.isna().sum().sum() == 0
    assert df.duplicated().sum() == 0
    assert df["product_id"].str.fullmatch(r"\d{8}").all()

    if df.empty:
        raise ValueError("No valid records remain after cleaning")

    logger.info("Total rows removed: %s", initial_count - len(df))
    logger.info("Clean row count: %s", len(df))
    logger.info("Data quality checks passed")

    return df


def load_data(df):
    logger.info("Connecting to PostgreSQL")

    url = URL.create(
        drivername="postgresql+psycopg2",
        username="train",
        password=os.environ["POSTGRES_PASSWORD"],
        host="postgresql_old",
        port=5432,
        database="traindb"
    )

    engine = create_engine(url)

    try:
        with engine.begin() as connection:

            df.head(0).to_sql(
                name="clean_data_transactions",
                con=connection,
                schema="public",
                if_exists="append",
                index=False,
                dtype={
                    "store_id": String(20),
                    "store_location": String(100),
                    "product_category": String(100),
                    "product_id": String(8),
                    "mrp": Numeric(12, 2),
                    "cp": Numeric(12, 2),
                    "discount": Numeric(12, 2),
                    "sp": Numeric(12, 2),
                    "date": Date()
                }
            )

            connection.execute(text(
                "TRUNCATE TABLE public.clean_data_transactions"
            ))

            df.to_sql(
                name="clean_data_transactions",
                con=connection,
                schema="public",
                if_exists="append",
                index=False,
                chunksize=1000
            )

            count = connection.execute(text(
                "SELECT COUNT(*) FROM public.clean_data_transactions"
            )).scalar_one()

            if count != len(df):
                raise ValueError("Loaded row count mismatch")

            logger.info("PostgreSQL row count: %s", count)

        logger.info("Full load completed successfully")

    finally:
        engine.dispose()


def main():
    raw_df = extract_data()
    clean_df = clean_data(raw_df)
    load_data(clean_df)

    logger.info("DataOps pipeline completed successfully")


if __name__ == "__main__":
    main()
