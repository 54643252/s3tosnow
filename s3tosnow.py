# streamlit_app.py
import os
import io
import csv
import streamlit as st
import boto3
import snowflake.connector
from botocore.exceptions import ClientError

# ---------------------------
# Config: read from st.secrets (deployed) OR connect.params (local)
# ---------------------------
def read_connect_params(path="connect.params"):
    params = {}
    if not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            params[k.strip()] = v.strip()
    return params

# prefer st.secrets (Streamlit Cloud). fallback to connect.params
def load_config():
    cfg = {}
    # from secrets (if available)
    try:
        # st.secrets returns a dict-like; this will raise if not present in local runs
        sec = dict(st.secrets)
    except Exception:
        sec = {}

    local = read_connect_params("connect.params")

    # combine: secrets override local
    combined = {}
    combined.update(local)
    combined.update(sec)
    return combined

params = load_config()

# required keys (we'll check later)
REQUIRED = [
    "aws_access_key_id",
    "aws_secret_access_key",
    "snowflake_user",
    "snowflake_password",
    "snowflake_account",
    "snowflake_warehouse",
    "snowflake_database",
    "snowflake_schema",
    # accept both spellings for role
    "snowflake_role",
    "sonwflake_role"
]

# helper to get param with fallback names
def get_param(p, default=None):
    return params.get(p, params.get(p.lower(), default))

AWS_ACCESS_KEY_ID = get_param("aws_access_key_id")
AWS_SECRET_ACCESS_KEY = get_param("aws_secret_access_key")
AWS_REGION = get_param("region_name", get_param("aws_region", "us-east-1"))

SNOWFLAKE_USER = get_param("snowflake_user")
SNOWFLAKE_PASSWORD = get_param("snowflake_password")
SNOWFLAKE_ACCOUNT = get_param("snowflake_account")
SNOWFLAKE_WAREHOUSE = get_param("snowflake_warehouse")
SNOWFLAKE_DATABASE = get_param("snowflake_database")
SNOWFLAKE_SCHEMA = get_param("snowflake_schema")
SNOWFLAKE_ROLE = get_param("snowflake_role", get_param("sonwflake_role", "PIPELINE_ROLE"))

# ensure minimal presence before continuing to UI
missing = []
for k in ["aws_access_key_id", "aws_secret_access_key", "snowflake_user", "snowflake_password",
          "snowflake_account", "snowflake_warehouse", "snowflake_database", "snowflake_schema"]:
    if not get_param(k):
        missing.append(k)
if missing:
    st.error(f"Missing configuration keys (provide in st.secrets or connect.params): {', '.join(missing)}")
    st.stop()

FILE_FORMAT = "PIPELINE_CSV_FORMAT"  # existing file format in Snowflake (unchanged)

# ---------------------------
# S3 and Snowflake clients
# ---------------------------
@st.cache_resource
def make_s3_client():
    return boto3.client(
        "s3",
        region_name=AWS_REGION,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )

def create_snowflake_conn():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        role=SNOWFLAKE_ROLE,
        client_session_keep_alive=True,
    )

# ---------------------------
# Hidden bucket -> stage mapping (you provided)
# Keep names exactly as you requested
# ---------------------------
BUCKET_TO_STAGE = {
    "boolean-migration-bucket": "stg_boolean_migration_bucket",
    "boolean-snowflake-demo": "stg_boolean_snowflake_demo",
    "cf-templates-ujtwtm0g7gdc-eu-north-1": "stg_cf_templates_ujtwtm0g7gdc_eu_north_1",
    "datamigratesri": "stg_datamigratesri",
    "mysql-boolean-bucket": "stg_mysql_boolean",
    "nowflake-pipeline": "stg_nowflake_pipeline",
}

# ---------------------------
# Utilities
# ---------------------------
def list_common_prefixes(s3_client, bucket, prefix=""):
    paginator = s3_client.get_paginator("list_objects_v2")
    prefixes = set()
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            prefixes.add(cp.get("Prefix"))
    return sorted(prefixes)

def list_files(s3_client, bucket, prefix=""):
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith("/"):
                keys.append(key)
    return keys

def infer_header_from_s3(s3_client, bucket, key, max_bytes=200000):
    """
    Read the first few bytes of the object and return a list of cleaned column names.
    Assumes plain CSV with header in first non-empty line.
    """
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{max_bytes}")
        raw = obj["Body"].read()
        text = raw.decode("utf-8", errors="replace")
        lines = [ln for ln in text.splitlines() if ln.strip()]
        if not lines:
            return []
        header_line = lines[0]
        reader = csv.reader([header_line])
        cols = next(reader)
        clean = []
        seen = {}
        for c in cols:
            name = "".join(ch if (ch.isalnum() or ch == "_") else "_" for ch in c.strip()).upper()
            name = name.strip("_") or "COL"
            if name in seen:
                seen[name] += 1
                name = f"{name}_{seen[name]}"
            else:
                seen[name] = 0
            clean.append(name)
        return clean
    except ClientError as e:
        st.error(f"S3 read error for {bucket}/{key}: {e}")
        return []
    except Exception as e:
        st.error(f"Header inference error for {bucket}/{key}: {e}")
        return []

def create_table_if_missing(cur, db, schema, table, cols):
    if not cols:
        raise ValueError("No columns to create table.")
    cols_sql = ", ".join([f'"{c}" STRING' for c in cols])
    sql = f'CREATE TABLE IF NOT EXISTS "{db}"."{schema}"."{table}" ({cols_sql});'
    cur.execute(sql)

# ---------------------------
# UI
# ---------------------------
st.set_page_config(page_title="S3 → Snowflake Loader", layout="wide")
st.title("S3 → Snowflake Loader")

st.markdown("Select S3 files and a target table name. The app will auto-create the table (STRING columns) and load data using the mapped stage.")

s3 = make_s3_client()

# 1) list buckets
try:
    buckets_resp = s3.list_buckets()
    buckets = [b["Name"] for b in buckets_resp.get("Buckets", [])]
except ClientError as e:
    st.error(f"Cannot list S3 buckets: {e}")
    st.stop()

if not buckets:
    st.warning("No S3 buckets available for these AWS credentials.")
    st.stop()

selected_bucket = st.selectbox("S3 Bucket", buckets)

# 2) prefix/folder selection
prefixes = list_common_prefixes(s3, selected_bucket, "")
prefix_choice = st.selectbox("Folder (prefix) — choose '' for root", [""] + prefixes)
if prefix_choice:
    deeper = list_common_prefixes(s3, selected_bucket, prefix_choice)
    deep = st.selectbox("Sub-folder (optional)", [""] + deeper)
    use_prefix = deep if deep else prefix_choice
else:
    use_prefix = ""

# 3) list files
files = list_files(s3, selected_bucket, use_prefix)
if not files:
    st.info("No files found in selected location.")
    selected_files = []
else:
    csv_files = [f for f in files if f.lower().endswith((".csv", ".csv.gz", ".csv.zip"))]
    selected_files = st.multiselect("Select CSV files to upload", csv_files, default=csv_files[:5])
    st.caption(f"{len(csv_files)} CSV files found in selected prefix.")

# 4) Snowflake target inputs (you can rename table)
st.write("---")
db = st.text_input("Database", value=SNOWFLAKE_DATABASE)
schema = st.text_input("Schema", value=SNOWFLAKE_SCHEMA)
table = st.text_input("Target Table (you can rename)", value="PIPELINE_STAGE_TABLE")

# stage mapping from bucket (hidden)
stage = BUCKET_TO_STAGE.get(selected_bucket)

# 5) Upload
if st.button("Upload selected files to Snowflake"):
    if not selected_files:
        st.error("Select at least one CSV file.")
    elif not stage:
        st.error(f"No stage mapping for bucket '{selected_bucket}'. Update BUCKET_TO_STAGE mapping.")
    else:
        # Build fully-qualified stage ref if necessary (keeps behavior but fixes common lookup error)
        # If the mapping already contains dots, assume it's fully qualified and use as-is.
        if "." in stage:
            stage_ref = stage
        else:
            # qualify with the db and schema the user entered (this is safe and preserves your mapping logic)
            stage_ref = f"{db}.{schema}.{stage}"

        st.info(f"Using stage @{stage_ref} for bucket {selected_bucket}")

        try:
            with create_snowflake_conn() as conn:
                with conn.cursor() as cur:
                    # set context (same as your original logic)
                    cur.execute(f"USE DATABASE IDENTIFIER('{db}')")
                    cur.execute(f"USE SCHEMA IDENTIFIER('{schema}')")

                    for key in selected_files:
                        st.write(f"Loading `{key}` -> {table} ...")

                        # infer header and create table if missing
                        cols = infer_header_from_s3(s3, selected_bucket, key)
                        if not cols:
                            st.error(f"Could not infer header for {key}. Skipping file.")
                            continue

                        try:
                            create_table_if_missing(cur, db, schema, table, cols)
                            st.write(f"Table {db}.{schema}.{table} exists or created.")
                        except Exception as e:
                            st.error(f"Failed to create table {table}: {e}")
                            continue

                        copy_sql = f"""
                            COPY INTO "{db}"."{schema}"."{table}"
                            FROM @{stage_ref}/{key}
                            FILE_FORMAT = (FORMAT_NAME = {FILE_FORMAT})
                            ON_ERROR = 'CONTINUE'
                        """
                        try:
                            cur.execute(copy_sql)
                            st.success(f"Started COPY for {key} into {db}.{schema}.{table} from @{stage_ref}")
                        except Exception as err:
                            st.error(f"Error loading {key}: {err}")

            st.success("All COPY commands executed. Check LOAD_HISTORY or Query History for detailed results.")
        except Exception as ex:
            st.error(f"Snowflake error: {ex}")
