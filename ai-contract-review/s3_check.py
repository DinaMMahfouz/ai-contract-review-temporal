"""Diagnose S3/e2 access for the contract-review pipeline.

Run from the ai-contract-review folder with the same venv the worker uses:
    python s3_check.py
"""
import os
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

BUCKET = os.environ["S3_BUCKET_NAME"]
PREFIX = "Legal-Docs/"

s3 = boto3.client(
    "s3",
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    endpoint_url=os.environ["AWS_S3_ENDPOINT_URL"],
    region_name=os.environ["AWS_REGION"],
    verify=False,
)

key_id = os.environ["AWS_ACCESS_KEY_ID"]
print(f"endpoint : {os.environ['AWS_S3_ENDPOINT_URL']}")
print(f"bucket   : {BUCKET}")
print(f"key id   : {key_id[:4]}...{key_id[-2:]}")
print()

# 1. Are the credentials themselves valid?
print("[1] list_buckets ...")
try:
    names = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    print(f"    OK - {names}")
except ClientError as e:
    print(f"    FAIL - {e.response['Error']['Code']}: {e.response['Error']['Message']}")
    print("    => credentials are invalid or deleted. Fix .env before anything else.")
    raise SystemExit(1)

# 2. Can this key read the bucket, and what is actually in it?
print(f"\n[2] list_objects_v2 on {BUCKET}/{PREFIX} ...")
try:
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)
    contents = resp.get("Contents", [])
    if not contents:
        print(f"    OK but EMPTY - nothing under '{PREFIX}'")
    for obj in contents:
        print(f"    {obj['Size']:>10,}  {obj['Key']}")
except ClientError as e:
    print(f"    FAIL - {e.response['Error']['Code']}: {e.response['Error']['Message']}")
    print("    => key is valid but cannot read this bucket (scope or 'Allow Listing').")

# 3. Exact keys the workflow asked for.
print("\n[3] head_object on the two paths the workflow used ...")
for key in [
    "Legal-Docs/Legal_Documents_-_Modernising_the_Formalities.pdf",
    "Legal-Docs/List of documents.pdf",
]:
    try:
        meta = s3.head_object(Bucket=BUCKET, Key=key)
        print(f"    OK   {meta['ContentLength']:>10,}  {key}")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        print(f"    FAIL {code:>10}  {key}")
        if code in ("403", "Forbidden"):
            print("           403 here can mean 'no permission' OR 'object does not exist'")
            print("           (S3 hides 404 as 403 when the key lacks ListBucket)")
