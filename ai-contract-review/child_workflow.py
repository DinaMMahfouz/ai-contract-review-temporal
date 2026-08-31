"""One PDF in, one structured summary out.

Runs as a child workflow so each PDF gets its own retry budget, its own entry
in the Temporal UI, and can fail without taking the batch down with it.
"""

import textwrap
from dataclasses import dataclass
from temporalio import workflow
from temporalio.exceptions import ApplicationError
from temporalio.common import RetryPolicy
from datetime import timedelta
from prompts import _SUMMARY_PROMPT

import json_repair

with workflow.unsafe.imports_passed_through():
 from activities import (extract_pdf_text, ExtractPDFTextInput,call_llm, CallLLMInput)

@dataclass
class PDFSummaryInput:
    s3_path: str
    
# frozen: this crosses a workflow boundary, so Temporal serialises it. Field
# types are enforced on decode in the PARENT - a str field receiving a list
# fails there, not here. See _as_text below.
@dataclass(frozen=True)
class PDFSummaryOutput:
    s3_path: str
    summary: str
    key_risks: str
  
DEFAULT_RETRY_POLICY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2,
    maximum_interval=timedelta(seconds=60),
    # Configuration and code errors cannot be fixed by trying again. Without this
    # a missing env var or a bad key burns 3 attempts and ~1 min of backoff.
    non_retryable_error_types=[
        "S3PermanentError",
        "LLMPermanentError",
        "ReportSchemaError",
        "KeyError",
        "AttributeError",
        "ImportError",
        "ModuleNotFoundError",
        "TypeError",
        "NameError",
    ],
)




def _as_text(value) -> str:
    """Both fields are typed str, but a model in JSON mode often returns a list
    (or a nested object) for key_risks. Temporal's converter refuses to decode
    that into a str field, so normalise here rather than widening the type.
    """
    if value is None:
        return ''
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return '\n'.join(f'- {_as_text(v).lstrip("- ")}' for v in value)
    if isinstance(value, dict):
        return '\n'.join(f'- {k}: {_as_text(v)}' for k, v in value.items())
    return str(value)


@workflow.defn
class PDFSummaryWorkflow:
    
    
    @workflow.run
    async def run(self, params:PDFSummaryInput) -> PDFSummaryOutput:
        
        extracted_md = await workflow.execute_activity(extract_pdf_text, 
                                                       ExtractPDFTextInput(s3_path=params.s3_path), 
                                                       retry_policy=DEFAULT_RETRY_POLICY, start_to_close_timeout=timedelta(minutes=5), heartbeat_timeout=timedelta(minutes=2))
        
        # Only the first 5k characters. Enough for a summary, and it keeps the
        # prompt inside a small local model's context window.
        prompt = _SUMMARY_PROMPT.format(text=extracted_md.markdown[:5000])
        llm_result=await workflow.execute_activity(call_llm, 
                                                   CallLLMInput(prompt=prompt),retry_policy=DEFAULT_RETRY_POLICY, start_to_close_timeout=timedelta(minutes=5), heartbeat_timeout=timedelta(minutes=3))  
        
        parsed_output = json_repair.loads(llm_result.content)
        if not isinstance(parsed_output, dict):
            raise ApplicationError(
                f"Summary for {params.s3_path} was "
                f"{type(parsed_output).__name__}, expected a JSON object",
                type="SummarySchemaError",
                non_retryable=True,
            )

        return PDFSummaryOutput(
            s3_path=params.s3_path,
            summary=_as_text(parsed_output.get('summary')),
            key_risks=_as_text(parsed_output.get('key_risks')),
        )