"""Temporal worker for the contract-review pipeline.

Registers both workflow types and both activities, then long-polls one task
queue. The worker holds all the code; the Temporal server holds all the state.
Nothing here listens on a port - work is pulled, never pushed.

Run with the project venv active:  python worker.py
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import logging
import os

from dotenv import load_dotenv
from temporalio.client import Client
from temporalio.worker import Worker

from activities import extract_pdf_text, call_llm
from child_workflow import PDFSummaryWorkflow
from parent_workflow import ContractReviewWorkflow

load_dotenv()

TEMPORAL_HOST= os.environ["TEMPORAL_HOST"]
TEMPORAL_NAMESPACE  = os.environ["TEMPORAL_NAMESPACE"]
TEMPORAL_TASK_QUEUE = os.environ["TEMPORAL_TASK_QUEUE"]

async def main():

    temporal_client = await Client.connect(TEMPORAL_HOST, 
                                           namespace=TEMPORAL_NAMESPACE)
    
    # Sync activities need an executor. Sizing it above the number of
    # concurrent PDFs keeps a slow LLM call from blocking the others.
    activity_executor = ThreadPoolExecutor(max_workers=10)

    worker = Worker(
        temporal_client,
        task_queue=TEMPORAL_TASK_QUEUE,
        workflows=[ContractReviewWorkflow, PDFSummaryWorkflow],
        activities=[extract_pdf_text, call_llm],
        activity_executor=activity_executor,
    )

    print(f"Worker running on: '{TEMPORAL_TASK_QUEUE}'")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())