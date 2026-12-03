from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, UploadFile, File, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timezone, timedelta
import os
import glob
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
# Ensure upload dir 
os.makedirs("uploads", exist_ok=True)

import logging
from src.infrastructure import init_db
from src.monitoring import SLAMonitor
from src.review_queue import ReviewQueueManager

logger = logging.getLogger(__name__)

sla_monitor = SLAMonitor()
queue_manager = ReviewQueueManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize DB tables on startup, then yield."""
    init_db()
    yield


app = FastAPI(title="Document Processing API - Review Dashboard", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ClaimRequest(BaseModel):
    user_id: str

class SubmitReviewRequest(BaseModel):
    user_id: str
    action: str  # COMPLETED, REJECTED
    corrections: Optional[Dict[str, Any]] = None
    reason: Optional[str] = None

@app.get("/api/queue")
def get_queue(limit: int = 50, offset: int = 0):
    # Watchdog: revert any stale CLAIMED items back to PENDING before serving queue
    queue_manager.revert_stale_claims(claim_timeout_minutes=int(os.getenv("REVIEW_CLAIM_TIMEOUT_MINUTES", "30")))
    items = queue_manager.get_pending_items(limit, offset)
    result = []
    
    for item in items:
        # Determine UI Priority
        priority_cat = "good"
        if item["priority"] >= 80:
            priority_cat = "urgent"
        elif item["priority"] >= 50:
            priority_cat = "warning"
            
        # Both are naive UTC datetimes — use UTC now to avoid timezone drift
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        sla_dt = datetime.fromisoformat(item["sla_deadline"].rstrip("Z"))
        hours_remaining = int((sla_dt - now).total_seconds() / 3600)
        
        # Build UI friendly fields array
        fields = []
        extracted = item["extracted_data"]
        for key, value in extracted.items():
            if not key.endswith("_confidence") and not key.endswith("_source"):
                conf_key = f"{key}_confidence"
                conf = extracted.get(conf_key, 1.0)
                fields.append({
                    "key": key.replace("_", " ").title(),
                    "raw_key": key,
                    "value": str(value) if value is not None else "",
                    "confidence": conf
                })
        
        result.append({
            "id": item["id"],
            "documentId": item["document_id"],
            "status": priority_cat,
            "slaHoursRemaining": max(0, hours_remaining),
            "priority": item["priority"],
            "fields": fields
        })
    return result

@app.post("/api/queue/{item_id}/claim")
def claim_item(item_id: str, req: ClaimRequest):
    success = queue_manager.claim_item(item_id, req.user_id)
    if not success:
        raise HTTPException(status_code=400, detail="Item already claimed or does not exist")
    return {"status": "success"}

@app.post("/api/queue/{item_id}/release")
def release_item(item_id: str, req: ClaimRequest):
    success = queue_manager.release_item(item_id, req.user_id)
    if not success:
        raise HTTPException(status_code=400, detail="Failed to release item")
    return {"status": "success"}

@app.post("/api/queue/{item_id}/submit")
def submit_review(item_id: str, req: SubmitReviewRequest):
    # Auto-claim if necessary to simplify UI constraints for demo purposes
    queue_manager.claim_item(item_id, req.user_id)
    
    success = queue_manager.submit_review(
        item_id=item_id,
        user_id=req.user_id,
        corrections=req.corrections or {},
        action=req.action,
        rejection_reason=req.reason
    )
    if not success:
        raise HTTPException(status_code=400, detail="Failed to submit review")
    return {"status": "success"}

@app.get("/api/stats")
def get_stats():
    stats = queue_manager.get_queue_stats()
    if stats:
        pending = stats.get("pending_items", 0)
        breached = stats.get("sla_breached", 0)
        sla_monitor.record_metrics({
            "review_queue_depth": pending,
            "sla_breach_percent": round(breached / max(pending, 1) * 100, 2),
        })
    return stats


@app.get("/api/health")
def get_health():
    """Returns SLA monitor system status and active alert count."""
    return sla_monitor.get_status()


def _extract_pdf_text(filepath: str) -> str:
    """Extract selectable text from a PDF using PyMuPDF."""
    import fitz  # PyMuPDF

    chunks: List[str] = []
    pdf_document = fitz.open(filepath)
    try:
        for page in pdf_document:
            chunks.append(page.get_text() or "")
    finally:
        pdf_document.close()
    return "\n".join(chunks)


def _extract_pdf_text_with_ocr(filepath: str) -> Tuple[str, int]:
    """OCR fallback for scanned/image-only PDFs."""
    import pytesseract  # type: ignore[import-not-found]
    from pdf2image import convert_from_path  # type: ignore[import-not-found]

    tesseract_cmd = os.getenv("TESSERACT_CMD")
    if tesseract_cmd:
        pytesseract.pytesseract.tesseract_cmd = tesseract_cmd

    dpi = int(os.getenv("OCR_DPI", "300"))
    max_pages = int(os.getenv("OCR_MAX_PAGES", "10"))
    poppler_path = os.getenv("POPPLER_PATH")
    pages = convert_from_path(filepath, dpi=dpi, poppler_path=poppler_path)
    if max_pages > 0:
        pages = pages[:max_pages]

    chunks: List[str] = []
    for page_image in pages:
        chunks.append(pytesseract.image_to_string(page_image) or "")
    return "\n".join(chunks), len(pages)


def _process_document_background(clean_id: str, filepath: str):
    """Background task to run the document through the pipeline with OCR fallback."""

    text = ""
    ocr_used = False
    min_text_chars = int(os.getenv("OCR_MIN_TEXT_CHARS", "60"))

    try:
        text = _extract_pdf_text(filepath)
    except Exception as e:
        logger.error(f"Failed to parse PDF {filepath}: {e}")
        return

    if len(text.strip()) < min_text_chars:
        logger.info(
            "Low selectable text detected for %s (%d chars). Triggering OCR fallback.",
            clean_id,
            len(text.strip()),
        )
        try:
            ocr_text, pages_ocrd = _extract_pdf_text_with_ocr(filepath)
            if len(ocr_text.strip()) > len(text.strip()):
                text = ocr_text
                ocr_used = True
                logger.info("OCR succeeded for %s (%d page(s) processed).", clean_id, pages_ocrd)
            else:
                logger.warning("OCR produced no better text for %s; continuing with original extraction.", clean_id)
        except Exception as ocr_exc:
            logger.warning("OCR fallback failed for %s: %s", clean_id, ocr_exc)

    if not text.strip():
        logger.error("No text could be extracted from %s after OCR fallback.", clean_id)
        return

    from src.workflow_executor import build_invoice_pipeline, WorkflowExecutor
    wf = build_invoice_pipeline()
    executor = WorkflowExecutor()
    
    logger.info("Starting pipeline execution for %s (ocr_used=%s)...", clean_id, ocr_used)
    try:
        executor.execute(
            workflow=wf,
            initial_context={
                "document_id": clean_id,
                "payload": text.encode('utf-8')
            }
        )
        logger.info(f"Pipeline execution completed for {clean_id}")
    except Exception as e:
        logger.error(f"Pipeline execution failed for {clean_id}: {e}", exc_info=True)

@app.post("/api/upload")
async def upload_document(background_tasks: BackgroundTasks, file: UploadFile = File(...)):
    """Upload a real document for end-to-end extraction and queueing."""
    import os as _os, time
    safe_name = _os.path.basename(file.filename or "upload")
    if not safe_name.lower().endswith(".pdf"):
        raise HTTPException(status_code=400, detail="Only PDFs are supported for upload.")
    
    clean_id = safe_name.rsplit(".", 1)[0] + f"_{int(time.time())}"
    filepath = f"uploads/{clean_id}.pdf"
    
    content = await file.read()
    with open(filepath, "wb") as f:
        f.write(content)
        
    background_tasks.add_task(_process_document_background, clean_id, filepath)
    
    return {
        "status": "success",
        "message": f"{file.filename} queued for processing",
        "ocr_enabled": True,
        "ocr_mode": "auto_fallback"
    }

@app.get("/api/documents/{document_id}")
def get_document(document_id: str):
    """Serve PDF or image file for previewing in the UI."""
    import re
    # First check uploads dir for PDF
    up_path = f"uploads/{document_id}.pdf"
    if os.path.exists(up_path):
        return FileResponse(up_path, media_type="application/pdf")
        
    # Then check sample_data for PDF documents
    matches = glob.glob(f"sample_data/documents/{document_id}*.pdf")
    if matches:
        return FileResponse(matches[0], media_type="application/pdf")
    
    # Check for scanned receipt images (JPG, PNG, etc.)
    # Handle document IDs like "scanned_receipt_X00016469612_timestamp_N"
    image_base = document_id
    if "scanned_receipt_" in document_id:
        # Extract the image name from between "scanned_receipt_" and the next underscore+timestamp
        match = re.search(r'scanned_receipt_([A-X0-9]+)_', document_id)
        if match:
            image_base = match.group(1)
    
    image_exts = ['.jpg', '.jpeg', '.png', '.gif']
    
    # Try by exact document_id first, then by extracted image base
    for base_name in [document_id, image_base]:
        for ext in image_exts:
            img_path = f"sample_data/scanned_receipts_images/{base_name}{ext}"
            if os.path.exists(img_path):
                media_type = f"image/{ext.lstrip('.')}"
                if ext == '.jpg':
                    media_type = "image/jpeg"
                return FileResponse(img_path, media_type=media_type)
        
        # Also glob for files starting with base_name
        matches = glob.glob(f"sample_data/scanned_receipts_images/{base_name}*")
        for match in matches:
            if any(match.lower().endswith(e) for e in image_exts):
                ext_used = os.path.splitext(match)[1].lower()
                media_type = f"image/{ext_used.lstrip('.')}"
                if ext_used == '.jpg':
                    media_type = "image/jpeg"
                return FileResponse(match, media_type=media_type)
        
    # As fallback, return 404
    raise HTTPException(status_code=404, detail="Document not found for preview")


@app.post("/api/seed")
def seed_demo_data(count: int = 10):
    """Seed the review queue with realistic sample documents for demo/testing."""
    import time as _time
    vendors = ["Acme Corp", "TechStart Inc", "Global Supply Co", "Premier Services", "Digital Solutions"]
    confidences = [0.75, 0.92, 0.65, 0.88, 0.71, 0.95, 0.58, 0.82, 0.99, 0.70]
    priorities = [90, 70, 50, 30, 80, 60, 40, 85, 55, 45]
    sla_hours_list = [2, 8, 24, 48, 4, 12, 36, 1, 6, 18]
    # Use a short epoch-based suffix so repeated seed calls always produce new doc IDs
    epoch_tag = str(int(_time.time()))[-6:]

    created_ids = []
    for i in range(count):
        doc_id = f"INV-{epoch_tag}-{i + 1:03d}"
        vendor_conf = confidences[i % len(confidences)]
        total_conf = confidences[(i + 3) % len(confidences)]
        extracted_data = {
            "invoice_number": doc_id,
            "invoice_number_confidence": 0.95,
            "invoice_number_source": "AI",
            "vendor_name": vendors[i % len(vendors)],
            "vendor_name_confidence": vendor_conf,
            "vendor_name_source": "AI",
            "invoice_date": "2026-03-01",
            "invoice_date_confidence": 0.92,
            "invoice_date_source": "AI",
            "total_amount": round(500 + i * 123.45, 2),
            "total_amount_confidence": total_conf,
            "total_amount_source": "AI",
            "tax_amount": round(50 + i * 12.34, 2),
            "tax_amount_confidence": 0.87,
            "tax_amount_source": "AI",
            "currency": "USD",
            "currency_confidence": 0.99,
            "currency_source": "AI",
        }
        item_id = queue_manager.add_to_queue(
            document_id=doc_id,
            extracted_data=extracted_data,
            priority=priorities[i % len(priorities)],
            sla_hours=sla_hours_list[i % len(sla_hours_list)],
        )
        if item_id:
            created_ids.append(item_id)

    return {"seeded": len(created_ids), "item_ids": created_ids}


# This rest endpoint is for the dev to erase all testing seeds from the queue after development
# @app.delete("/api/reset")
# def reset_all_data():
#     """Wipe all rows from review_queue and document_metadata tables (dev/test only)."""
#     from src.infrastructure import SessionLocal, ReviewItem, DocumentMetadata, redis_client
#     if not SessionLocal:
#         raise HTTPException(status_code=503, detail="No database available.")
#     with SessionLocal() as session:
#         try:
#             deleted_queue = session.query(ReviewItem).delete()
#             deleted_docs = session.query(DocumentMetadata).delete()
#             session.commit()
#         except Exception as e:
#             session.rollback()
#             raise HTTPException(status_code=500, detail=str(e))
#     if redis_client:
#         redis_client.flushdb()
#     return {
#         "status": "ok",
#         "deleted_queue_items": deleted_queue,
#         "deleted_documents": deleted_docs,
#     }

# # ── Serve the built React/Vite UI ──────────────────────────────────────────
# _UI_DIST = os.path.join(os.path.dirname(__file__), "..", "ui", "dist")
# if os.path.isdir(_UI_DIST):
#     app.mount("/assets", StaticFiles(directory=os.path.join(_UI_DIST, "assets")), name="assets")

#     @app.get("/", include_in_schema=False)
#     @app.get("/{full_path:path}", include_in_schema=False)
#     def serve_ui(full_path: str = ""):
#         # Don't intercept /api/* routes
#         if full_path.startswith("api/"):
#             raise HTTPException(status_code=404)
#         index = os.path.join(_UI_DIST, "index.html")
#         return FileResponse(index)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("src.api:app", host="0.0.0.0", port=8000, reload=True)
