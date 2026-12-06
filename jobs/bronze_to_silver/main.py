
import argparse
import os
import tempfile
from pathlib import Path

import pandas as pd
import geopandas as gpd
from google.cloud import storage


# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ID = "tcampo-cmp"

BRONZE_PREFIX = "cmp_etl_zak/bronze"
SILVER_PREFIX = "cmp_etl_zak/silver"

# CSV conversion settings
KEEP_COLUMNS = None
ROUND_DECIMALS = None
SKIP_EXISTING = True

# Shapefile conversion settings
SHAPE_KEEP_COLUMNS = None
SIMPLIFY_TOLERANCE = None
COMPRESSION = "zstd"
COMPRESSION_LEVEL = 15

# Bronze folder -> Silver folder
FOLDER_MAPPING = {
    "1_raw_pass": "1_raw_pass",
    "2_raw_truck": "2_raw_truck",
    "3_shapefiles": "3_shapefiles",
}


# ============================================================
# CSV PROCESSING
# ============================================================

def convert_csv(input_path, output_path):

    print(f"Processing CSV: {input_path.name}")

    try:
        df = pd.read_csv(
            input_path,
            usecols=KEEP_COLUMNS,
            low_memory=False
        )

    except pd.errors.EmptyDataError:
        print(f"Empty CSV skipped: {input_path.name}")
        return False

    # Downcast integers
    for col in df.select_dtypes(include=["int64"]).columns:
        df[col] = pd.to_numeric(
            df[col],
            downcast="integer"
        )

    # Downcast floats
    for col in df.select_dtypes(include=["float64"]).columns:

        if ROUND_DECIMALS is not None:
            df[col] = df[col].round(ROUND_DECIMALS)

        df[col] = pd.to_numeric(
            df[col],
            downcast="float"
        )

    # Convert low-cardinality text columns to categories
    for col in df.select_dtypes(
        include=["object", "string"]
    ).columns:

        if df[col].nunique(dropna=False) / max(len(df), 1) < 0.5:
            df[col] = df[col].astype("category")

    # Save Parquet
    df.to_parquet(
        output_path,
        engine="pyarrow",
        compression="zstd",
        index=False
    )

    print(f"Rows: {len(df):,}")
    print(f"Output: {output_path.name}")

    return True


# ============================================================
# SHAPEFILE PROCESSING
# ============================================================

def convert_shapefile(input_path, output_path):

    print(f"Processing shapefile ZIP: {input_path.name}")

    gdf = gpd.read_file(str(input_path))

    if SHAPE_KEEP_COLUMNS is not None:

        cols = list(dict.fromkeys([
            *SHAPE_KEEP_COLUMNS,
            "geometry"
        ]))

        gdf = gdf[
            [c for c in cols if c in gdf.columns]
        ]

    if SIMPLIFY_TOLERANCE is not None:

        gdf["geometry"] = gdf.geometry.simplify(
            SIMPLIFY_TOLERANCE,
            preserve_topology=True
        )

    # Convert low-cardinality text columns to categories
    for col in gdf.select_dtypes(
        include=["object", "string"]
    ).columns:

        if gdf[col].nunique(dropna=False) / max(len(gdf), 1) < 0.5:
            gdf[col] = gdf[col].astype("category")

    # Save GeoParquet
    gdf.to_parquet(
        output_path,
        engine="pyarrow",
        compression=COMPRESSION,
        compression_level=COMPRESSION_LEVEL,
        index=False
    )

    print(f"Features: {len(gdf):,}")
    print(f"Output: {output_path.name}")

    return True


# ============================================================
# MAIN CLOUD STORAGE PROCESS
# ============================================================

def process_file(bucket_name, object_name):

    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(bucket_name)

    # Identify the Bronze folder
    bronze_relative = object_name.replace(
        f"{BRONZE_PREFIX}/",
        "",
        1
    )

    folder_name = bronze_relative.split("/")[0]

    if folder_name not in FOLDER_MAPPING:
        raise ValueError(
            f"Unsupported Bronze folder: {folder_name}"
        )

    filename = Path(object_name).name
    extension = Path(filename).suffix.lower()

    if folder_name in ["1_raw_pass", "2_raw_truck"]:
        if extension != ".csv":
            raise ValueError(
                f"Expected CSV file, received: {filename}"
            )

    elif folder_name == "3_shapefiles":
        if extension != ".zip":
            raise ValueError(
                f"Expected ZIP file, received: {filename}"
            )

    # Determine Silver output path
    silver_folder = FOLDER_MAPPING[folder_name]

    output_extension = (
        ".parquet"
    )

    output_filename = (
        Path(filename).stem + output_extension
    )

    output_object = (
        f"{SILVER_PREFIX}/{silver_folder}/{output_filename}"
    )

    input_blob = bucket.blob(object_name)
    output_blob = bucket.blob(output_object)

    # Idempotency: skip if output already exists
    if SKIP_EXISTING and output_blob.exists():
        print(f"SKIP: Silver output already exists: {output_object}")
        return

    print("========================================")
    print("BRONZE TO SILVER PROCESSING")
    print("========================================")
    print(f"Bucket: {bucket_name}")
    print(f"Bronze: {object_name}")
    print(f"Silver: {output_object}")

    with tempfile.TemporaryDirectory() as temp_dir:

        temp_dir = Path(temp_dir)

        local_input = temp_dir / filename
        local_output = temp_dir / output_filename

        # Download Bronze object
        print("Downloading Bronze file...")

        input_blob.download_to_filename(str(local_input))

        print(
            f"Downloaded: "
            f"{local_input.stat().st_size / (1024 * 1024):.2f} MB"
        )

        # Process file
        if folder_name in ["1_raw_pass", "2_raw_truck"]:

            processed = convert_csv(
                local_input,
                local_output
            )

        else:

            processed = convert_shapefile(
                local_input,
                local_output
            )

        if not processed:
            print("No output generated. Processing skipped.")
            return

        # Upload to Silver
        print("Uploading to Silver...")

        output_blob.upload_from_filename(
            str(local_output)
        )

        print(
            f"Uploaded: gs://{bucket_name}/{output_object}"
        )

    print("========================================")
    print("PROCESSING COMPLETE")
    print("========================================")


# ============================================================
# COMMAND LINE ENTRY POINT
# ============================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bucket",
        required=True
    )

    parser.add_argument(
        "--object",
        required=True
    )

    args = parser.parse_args()

    process_file(
        bucket_name=args.bucket,
        object_name=args.object
    )
