"""Activities: every side effect in the pipeline lives here.

Workflow code must be deterministic - it is replayed from event history after a
crash and has to make identical decisions each time. Network calls, disk access,
clocks and randomness therefore all belong in activities, which Temporal runs
once and records the result of.
"""

import os
import math
import tempfile
from dataclasses import dataclass
import boto3
try:
    import pymupdf
except ImportError:  # PyMuPDF < 1.24.3 only exposed the legacy 'fitz' name
    import fitz as pymupdf
import pymupdf4llm
from dotenv import load_dotenv
from openai import (OpenAI, AuthenticationError, PermissionDeniedError,
                    NotFoundError, BadRequestError)
from temporalio import activity
from temporalio.exceptions import ApplicationError
from botocore.exceptions import ClientError
from pathlib import Path

load_dotenv()

# NOTE: these are sync (def, not async def) on purpose. boto3, PyMuPDF and the
# OpenAI client all block; as async activities they ran on the worker's event
# loop and starved workflow tasks (TMPRL1104 'task duration exceeded'). The
# worker runs them in a thread pool instead - see activity_executor in worker.py.

@dataclass
class ExtractPDFTextInput:
    s3_path: str
    batch_size: int =2
    
@dataclass
class ExtractPDFTextOutput:
    s3_path: str
    markdown: str
    page_count: int

@dataclass
class CallLLMInput:
    prompt: str

@dataclass
class CallLLMOutput:
    content: str
    
def get_s3_client():
    return boto3.client(
        's3',
        aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
        aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
        endpoint_url=os.environ['AWS_S3_ENDPOINT_URL'],
        region_name=os.environ['AWS_REGION'],
        verify=False,  # TEMP: corporate TLS-inspection proxy presents a self-signed cert.
                       # Unblocks local dev only — replace with a proper CA bundle path before
                       # running against anything that isn't a throwaway tutorial bucket.
    )
# S3 error codes that retrying cannot fix: auth is wrong, or the key is not there.
_PERMANENT_S3_ERRORS = {
    '400', '401', '403', 'AccessDenied', 'Forbidden', 'InvalidAccessKeyId',
    'SignatureDoesNotMatch', '404', 'NoSuchKey', 'NoSuchBucket',
}

def parse_s3_path(s3_path:str):
    s3_path_no_scheme = s3_path.replace('s3://', '')
    bucket, key = s3_path_no_scheme.split('/', 1)
    return bucket, key

@activity.defn
def extract_pdf_text(params:ExtractPDFTextInput) -> ExtractPDFTextOutput:
    """Download one PDF from S3 and convert it to markdown.

    Heartbeats per batch of pages so a long document doesn't trip the caller's
    heartbeat_timeout, and so progress is visible in the Temporal UI.
    """
    activity.logger.info(f'Extracting text from {params.s3_path}')
    
    activity.heartbeat({"stage":"downloading", "s3_path":params.s3_path, 
                        "pages_done":0, "chars_extracted":0})
    
    s3_client = get_s3_client()
    bucket, key = parse_s3_path(params.s3_path)
    file_name = Path(key).name
    TEMP_DIR = os.environ.get('TEMP_DIR') or tempfile.gettempdir()
    temp_dir_path = Path(TEMP_DIR)
    temp_dir_path.mkdir(parents=True, exist_ok=True)
    localpath=str(temp_dir_path / file_name)
    try:
        s3_client.download_file(bucket, key, localpath)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        if code in _PERMANENT_S3_ERRORS:
            # Bad credentials or a missing object will never succeed on retry.
            raise ApplicationError(
                f'{params.s3_path} unreachable ({code}): {exc}',
                type='S3PermanentError',
                non_retryable=True,
            ) from exc
        raise
    
    with pymupdf.open(localpath) as doc:
        total_pages=doc.page_count
    activity.logger.info(f'Total pages: {total_pages}')
    
    all_text_chunks=[]
    total_char_num=0
    num_batches = math.ceil(total_pages/params.batch_size)
    
    for batch_idx in range(num_batches):
        start_page = batch_idx*params.batch_size
        end_page = min((batch_idx+1)*params.batch_size, total_pages)
       
        batch_md=pymupdf4llm.to_markdown(localpath, pages=list(range(start_page, end_page)))
        all_text_chunks.append(batch_md)
        total_char_num+=len(batch_md)
        
        activity.heartbeat({"stage":"extracting", "s3_path":params.s3_path,
                        "pages_done":end_page, "total_pages":total_pages,
                        "chars_extracted":total_char_num, "batch": f'{start_page +1}-{end_page}',
                           "progress_percent": round(end_page/total_pages*100)})
    
    full_md= "\n\n".join(all_text_chunks)
    activity.logger.info(f'Total characters: {total_char_num}')
    return ExtractPDFTextOutput(s3_path=params.s3_path,
                                markdown=full_md, page_count=total_pages)

@activity.defn
def call_llm(params:CallLLMInput) -> CallLLMOutput:
    """Send one prompt to any OpenAI-compatible endpoint and return the text.

    Backend is chosen entirely by environment: OPENAI_BASE_URL points at Ollama,
    OpenRouter, or OpenAI, and nothing else in the codebase changes.
    """
    model = os.environ.get('OPENROUTER_MODEL', "openai/gpt-4o-mini")
    base_url = os.environ.get('OPENAI_BASE_URL', "https://openrouter.ai/api/v1")
    # Both prompts demand a bare JSON object. JSON mode makes the server enforce
    # that, which small local models need. Set LLM_JSON_MODE=0 if a model or
    # provider rejects response_format.
    json_mode = os.environ.get('LLM_JSON_MODE', '1').lower() not in ('0', 'false', 'no')
    activity.logger.info(f'Calling LLM: {model} @ {base_url} (json_mode={json_mode})')
    activity.heartbeat({"stage":"calling_llm", "prompt_chars":len(params.prompt),
                        "model":model})

    llm_client = OpenAI(api_key=os.environ['OPENROUTER_API_KEY'],
                        base_url=base_url)

    # Streamed so the activity can heartbeat while the model generates. A local
    # model can take longer than the caller's heartbeat_timeout to produce a full
    # response; without this the activity is killed mid-generation.
    request_kwargs = {}
    if json_mode:
        request_kwargs["response_format"] = {"type": "json_object"}

    try:
        response_stream = llm_client.chat.completions.create(
            model=model,
            messages=[
                {"role": "user", "content": params.prompt}
            ],
            max_tokens=8000,
            temperature=0.5,
            top_p=1,
            frequency_penalty=0,
            presence_penalty=0,
            stream=True,
            **request_kwargs,
        )
    except (AuthenticationError, PermissionDeniedError, NotFoundError,
            BadRequestError) as exc:
        # 401/403/404/400 from the model provider: config is wrong, not flaky.
        raise ApplicationError(
            f'{model} @ {base_url} rejected the request: {exc}',
            type='LLMPermanentError',
            non_retryable=True,
        ) from exc

    parts = []
    char_count = 0
    for chunk in response_stream:
        if not chunk.choices:
            continue
        delta = chunk.choices[0].delta.content
        if not delta:
            continue
        parts.append(delta)
        char_count += len(delta)
        activity.heartbeat({"stage":"streaming", "model":model,
                            "chars_generated":char_count})

    content = "".join(parts)

    if not content.strip():
        raise RuntimeError(f"{model} returned an empty response")

    activity.logger.info(f'LLM response chars: {len(content)}')
    activity.logger.debug(f'LLM response: {content}')

    return CallLLMOutput(content=content)
