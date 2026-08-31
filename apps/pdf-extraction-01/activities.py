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
from helpers import *

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)
load_dotenv()
#-----------------------------------------------------------------------------------
@activity.defn
async def download_pdf(params:DownloadInput) -> DownloadOutput:
    bucket, key = parse_s3_path(params.s3_path)
    file_name = Path(key).name
    localpath=str(Path(TEMP_DIR) / file_name)
    activity.logger.info(f'Downloading: s3://{bucket}/{key} to {localpath}')
    s3_client = get_s3_client()
    s3_client.download_file(bucket, key, localpath)
    
    logger.info(f'Downloaded: s3://{bucket}/{key} to {localpath}')
    return DownloadOutput(local_path=localpath)

#-----------------------------------------------------------------------------------
@activity.defn
async def extract_markdown(params:ExtractMarkdownInput) -> ExtractMarkdownOutput:
    logger.info(f'Extracting markdown from {params.local_path}')
    
    markdown = pymupdf4llm.to_markdown(params.local_path)
    
    logger.info(f'Extraction completed -{len(markdown)} characters')
    return ExtractMarkdownOutput(markdown=markdown)

#-----------------------------------------------------------------------------------
@activity.defn
async def upload_markdown(params:UploadMarkdownInput) -> UploadMarkdownOutput:
    bucket, key = parse_s3_path(params.s3_path)
    md_key=key.replace('.pdf', '.md')
    
    activity.logger.info(f'Uploading {len(params.markdown)} characters to s3://{bucket}/{md_key}')
    s3_client = get_s3_client()
    s3_client.put_object(Bucket=bucket, Key=md_key, Body=params.markdown.encode('utf-8'), 
                         ContentType='text/markdown')
    
    output_s3_path = f's3://{bucket}/{md_key}'
    logger.info(f'Uploaded {len(params.markdown)} characters to {output_s3_path}')
    return UploadMarkdownOutput(s3_path=output_s3_path)
    