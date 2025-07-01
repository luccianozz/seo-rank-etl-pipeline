import sys
import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, explode, concat_ws
from datetime import datetime, timedelta, timezone

# Glue Job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# Initialize contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --- S3 configuration ---
bucket = "ydp-seo-rank-data-bucket-orchestrated"
base_prefix = "raw/seo_rank_data/"
utc_minus_5 = timezone(timedelta(hours=-5))
target_date = datetime.now(utc_minus_5).strftime("%Y-%m-%d")

# --- Use boto3 to recursively find matching files ---
s3 = boto3.client("s3")
input_files = []
continuation_token = None

while True:
    list_kwargs = {
        "Bucket": bucket,
        "Prefix": base_prefix,
        "MaxKeys": 1000,
    }
    if continuation_token:
        list_kwargs["ContinuationToken"] = continuation_token

    response = s3.list_objects_v2(**list_kwargs)

    for obj in response.get("Contents", []):
        key = obj["Key"]
        if (
            key.endswith(".json.gz")
            and f"date={target_date}/" in key
        ):
            try:
                s3.head_object(Bucket=bucket, Key=key)
                input_files.append(f"s3://{bucket}/{key}")
            except s3.exceptions.ClientError as e:
                print(f"Skipping missing or inaccessible file: s3://{bucket}/{key} - {e}")

    if response.get("IsTruncated"):
        continuation_token = response.get("NextContinuationToken")
    else:
        break

# --- Exit if no valid files found ---
if not input_files:
    print(f"[INFO] No valid files found for date={target_date} in s3://{bucket}/{base_prefix}")
    job.commit()
    sys.exit()

# --- Read JSON files ---
df = spark.read.json(input_files, multiLine=True)

# --- Transformations ---
df_pages = df.select(explode(col("pages")).alias("page"), col("metadata"))

df_flat = df_pages.select(
    col("page.page").alias("page_number"),
    col("page.status").alias("status"),
    col("page.data.data.searchResources.resources").alias("resources"),
    col("metadata.*")
)

df_resources = df_flat.select(
    explode(col("resources")).alias("resource"),
    col("page_number"),
    col("collection_timestamp"),
    col("search_query"),
    col("sort_type"),
    col("client_type"),
    col("date")
)

df_resources = df_resources.select(
    col("resource.*"),
    "page_number",
    "collection_timestamp",
    "search_query",
    "sort_type",
    "client_type",
    "date"
)

df_transformed = df_resources \
    .withColumn("taxonomyTags_ids", concat_ws(", ", col("taxonomyTags.id"))) \
    .withColumn("subjectAreas_ids", concat_ws(", ", col("subjectAreas.id"))) \
    .withColumn("subjectAreas_names", concat_ws(", ", col("subjectAreas.name"))) \
    .withColumn("resourceCategories_ids", concat_ws(", ", col("resourceCategories.id"))) \
    .withColumn("resourceCategories_names", concat_ws(", ", col("resourceCategories.name"))) \
    .drop("taxonomyTags", "subjectAreas", "resourceCategories")

df_final = df_transformed.withColumn("gradeLevel", explode("gradeLevels"))
df_final = df_final \
    .withColumn("gradeLevel_id", col("gradeLevel.id")) \
    .withColumn("gradeLevel_name", col("gradeLevel.name")) \
    .drop("gradeLevels", "gradeLevel")

# dynamic partition overwrite
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

# sanity check
df_final_filtered = df_final.filter(col("date") == target_date)


output_path = "s3://ydp-seo-rank-data-bucket-orchestrated/processed/seo_rank_data/"
df_final_filtered.write \
    .mode("overwrite") \
    .partitionBy("date", "search_query", "sort_type", "client_type") \
    .parquet(output_path)

# --- Commit job ---
job.commit()
