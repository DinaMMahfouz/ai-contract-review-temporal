import os
import sys
import tempfile
import logging
from pathlib import Path
import boto3
import urllib3
import pymupdf4llm
from dotenv import load_dotenv

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)  # TEMP: paired with verify=False below

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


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
    
def parse_s3_path(s3_path:str):
    s3_path_no_scheme = s3_path.replace('s3://', '')
    bucket, key = s3_path_no_scheme.split('/', 1)
    return bucket, key

def download_pdf(s3_path:str)->str:
    bucket, key = parse_s3_path(s3_path)
    file_name = Path(key).name
    localpath=str(Path(TEMP_DIR) / file_name)
    logger.info(f'Downloading: s3://{bucket}/{key} to {localpath}')
    s3_client = get_s3_client()
    s3_client.download_file(bucket, key, localpath)
    
    logger.info(f'Downloaded: s3://{bucket}/{key} to {localpath}')
    return localpath
    
    
    
def extract_markdown(local_pdf_path:str)->str:
    logger.info(f'Extracting markdown from {local_pdf_path}')
    
    markdown = pymupdf4llm.to_markdown(local_pdf_path)
    
    logger.info(f'Extraction completed -{len(markdown)} characters')
    return markdown

def upload_markdown(markdown:str, original_s3_path:str)->str:
    bucket, key = parse_s3_path(original_s3_path)
    md_key=key.replace('.pdf', '.md')
    
    logger.info(f'Uploading {len(markdown)} characters to s3://{bucket}/{md_key}')
    s3_client = get_s3_client()
    s3_client.put_object(Bucket=bucket, Key=md_key, Body=markdown.encode('utf-8'), 
                         ContentType='text/markdown')
    
    output_s3_path = f's3://{bucket}/{md_key}'
    logger.info(f'Uploaded {len(markdown)} characters to {output_s3_path}')
    return output_s3_path
    
    
def process_pdf(s3_path:str)->str:
    logger.info(f'Processing {s3_path}')
    local_pdf_path = download_pdf(s3_path)
    markdown = extract_markdown(local_pdf_path)
    output_s3_path = upload_markdown(markdown, s3_path)
    
    logger.info(f'Processed {s3_path} to {output_s3_path}')
    return output_s3_path

if __name__ == '__main__':
    
    output_s3_path = process_pdf(sys.argv[1])
    
    print(output_s3_path)
    
    
    