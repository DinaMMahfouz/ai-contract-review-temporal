from datetime import datetime
from dataclasses import dataclass
from temporalio import workflow
from temporalio.common import RetryPolicy
from datetime import timedelta

with workflow.unsafe.imports_passed_through():
 from activities import (download_pdf, extract_markdown, upload_markdown)
 from helpers import (
     DownloadInput, DownloadOutput,
     ExtractMarkdownInput, ExtractMarkdownOutput,
     UploadMarkdownInput, UploadMarkdownOutput,
 )


@dataclass
class PDFPipelineInput:
    s3_path: str
    
@dataclass
class PDFPipelineOutput:
    s3_path: str
    
    
DEFAULT_RETRY_POLICY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2,
    maximum_interval=timedelta(seconds=60),
)

@workflow.defn
class PDFPipelineWorkflow:
   
    
    @workflow.run
    async def run(self, params: PDFPipelineInput) -> PDFPipelineOutput:
        
        workflow.logger.info(f'Processing {params.s3_path}')
        
        #Download PDF from S3
        download_input = DownloadInput(s3_path=params.s3_path)
        download_output = await workflow.execute_activity(download_pdf, download_input,
        result_type=DownloadOutput,
        retry_policy=DEFAULT_RETRY_POLICY, start_to_close_timeout=timedelta(minutes=3))
        
        #Extract PDF to Markdown
        extract_input = ExtractMarkdownInput(local_path=download_output.local_path)
        extract_output = await workflow.execute_activity(extract_markdown, extract_input,
        result_type=ExtractMarkdownOutput,
        retry_policy=DEFAULT_RETRY_POLICY, start_to_close_timeout=timedelta(minutes=5))
        
        #Upload Markdown to S3
        upload_input = UploadMarkdownInput(markdown=extract_output.markdown, s3_path=params.s3_path)
        upload_output = await workflow.execute_activity(upload_markdown, upload_input,
        result_type=UploadMarkdownOutput,
        retry_policy=DEFAULT_RETRY_POLICY, start_to_close_timeout=timedelta(minutes=3))
        
        workflow.logger.info(f'Processed {params.s3_path} to {upload_output.s3_path}')
        return PDFPipelineOutput(s3_path=upload_output.s3_path)