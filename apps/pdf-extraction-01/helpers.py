import os
import sys
import tempfile
import logging
from pathlib import Path
import boto3
import urllib3
import pymupdf4llm
from dotenv import load_dotenv
from dataclasses import dataclass
from temporalio import activity

load_dotenv()

AWS_ACCESS_KEY_ID = os.environ['AWS_ACCESS_KEY_ID']
AWS_SECRET_ACCESS_KEY = os.environ['AWS_SECRET_ACCESS_KEY']
AWS_REGION = os.environ['AWS_REGION']
AWS_S3_ENDPOINT_URL = os.environ['AWS_S3_ENDPOINT_URL']
S3_BUCKET_NAME = os.environ['S3_BUCKET_NAME']    
TEMP_DIR = os.environ['TEMP_DIR']

os.makedirs(TEMP_DIR, exist_ok=True)

def get_s3_client():
    return boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        endpoint_url=AWS_S3_ENDPOINT_URL,
        region_name=AWS_REGION,
        verify=False,  # TEMP: corporate TLS-inspection proxy presents a self-signed cert.
                       # Unblocks local dev only — replace with a proper CA bundle path before
                       # running against anything that isn't a throwaway tutorial bucket.
    )
@dataclass   
class DownloadInput:
    s3_path: str

@dataclass
class DownloadOutput:
    local_path: str
    
@dataclass
class ExtractMarkdownInput:
    local_path: str

@dataclass
class ExtractMarkdownOutput:
    markdown: str
    
@dataclass
class UploadMarkdownInput:
    markdown: str
    s3_path: str
    
@dataclass
class UploadMarkdownOutput:
    s3_path: str
    
    
def parse_s3_path(s3_path:str):
    s3_path_no_scheme = s3_path.replace('s3://', '')
    bucket, key = s3_path_no_scheme.split('/', 1)
    return bucket, key
