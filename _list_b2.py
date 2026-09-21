"""Read-only: list objects in the bucket so we can see exact spot key names."""
import os
from dotenv import load_dotenv
import boto3
from botocore.config import Config

load_dotenv()
import b2_config

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["B2_ENDPOINT"],
    aws_access_key_id=os.environ["B2_KEY_ID"],
    aws_secret_access_key=os.environ["B2_APP_KEY"],
    config=Config(signature_version="s3v4"),
)
bucket = os.environ["B2_BUCKET"]

print("=== ALL objects in bucket (key | size bytes) ===")
paginator = s3.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket=bucket):
    for obj in page.get("Contents", []):
        print(f"{obj['Key']!r}  |  {obj['Size']}")

print("\n=== What the code is looking for ===")
for inst, name in b2_config.SPOT_FILES.items():
    key = f"{b2_config.PREFIXES['spot']}/{name}"
    print(f"{inst}: {key!r}")
    try:
        s3.head_object(Bucket=bucket, Key=key)
        print("   FOUND")
    except Exception as e:
        code = getattr(e, "response", {}).get("Error", {}).get("Code")
        print(f"   NOT FOUND (code={code})")
