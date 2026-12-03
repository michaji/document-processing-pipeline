# Document Processing Pipeline

A prototype AI-powered document processing platform for extracting structured financial data from raw documents. Its design target is **5,000 documents/hour** peak throughput; this is not a measured result.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Environment Variables](#environment-variables)
- [Setup & Installation](#setup--installation)
- [Running the Services](#running-the-services)
- [API Reference](#api-reference)
- [Testing](#testing)
- [Configuration](#configuration)
- [SLA Definitions](#sla-definitions)
- [Design Docs](#design-docs)

---

## Overview

This pipeline takes raw PDF or document payloads, runs them through an LLM-powered extraction engine (backed by [Anthropic Claude](https://www.anthropic.com/)), validates the extracted financial fields, routes low-confidence results to a human review queue, and produces dual-format output (JSON + Parquet). A React-based review dashboard lets human operators audit and correct extracted data.


![DocAI Studio - Human Review Dashboard](docs/images/dashboard-screenshot.png)

Key capabilities:

- **Idempotent processing** — SHA-256 content-addressed deduplication (Redis-backed, in-memory fallback)
- **DAG workflow engine** — parallel branch execution, cycle detection, conditional routing, fan-out/fan-in
- **Human-in-the-loop** — atomic claim/release queue with SLA-aware priority ordering and correction feedback loop
- **Dual output** — atomic JSON + Parquet (Snappy) writes via temp-file rename strategy (zero data loss)
- **Field-level locking** — `HUMAN`-sourced corrections are never overwritten by future AI re-runs
- **Full audit trail** — every field change and state transition is timestamped and stored
- **SLA monitoring** — real-time alert evaluation with configurable thresholds
- **Circuit breaker + retry** — exponential backoff with full jitter; sliding-window circuit breaker for LLM/OCR APIs

---
<!-- suggested placement -->
![System Architecture](docs/images/architecture-diagram.png)

## Architecture

```
┌───────────────────────────────────────────────────────────────────┐
│                        FastAPI Backend (src/api.py)               │
│  POST /api/upload  →  Background PDF parse  →  Workflow Executor  │
│  GET /api/queue    →  Review Queue Manager                        │
│  GET /api/stats    →  SLA Monitor                                 │
│  GET /api/health   →  System Health                               │
└───────────┬───────────────────────────────────────────────────────┘
            │
            ▼
┌───────────────────────┐       ┌──────────────────────────────┐
│  WorkflowExecutor     │       │  ExtractionModule            │
│  (DAG engine)         │──────▶│  (LLM extract + validate)    │
│  src/workflow_executor│       │  src/extraction_module.py    │
│  .py                  │       └──────────────────────────────┘
└───────────┬───────────┘
            │
    ┌───────▼────────┐     ┌─────────────────────┐
    │  PostgreSQL DB │     │  Redis               │
    │  (review_queue │     │  (idempotency store, │
    │   + doc meta)  │     │   checkpoints,       │
    └────────────────┘     │   rate limiter)      │
                           └─────────────────────┘

┌───────────────────────────────────────────┐
│  React Dashboard UI  (ui/)                │
│  Vite + TypeScript + React 18             │
│  Runs on http://localhost:5173            │
└───────────────────────────────────────────┘
```

### Component Breakdown

| Module | File | Responsibility |
|---|---|---|
| **Extraction Module** | `src/extraction_module.py` | LLM extraction, idempotency, state machine, dual output, audit trail |
| **Workflow Executor** | `src/workflow_executor.py` | DAG construction, parallel execution, rate limiting, checkpoints |
| **Review Queue** | `src/review_queue.py` | Atomic claim/release, SLA priority ordering, correction submission |
| **Monitoring** | `src/monitoring.py` | Real-time SLA evaluation, alert triggering |
| **Infrastructure** | `src/infrastructure.py` | Redis + PostgreSQL connection setup, SQLAlchemy ORM models |
| **API** | `src/api.py` | FastAPI routes for queue, upload, stats, health |
| **Dashboard UI** | `ui/src/App.tsx` | React review dashboard with inline field editing |

### Processing Pipeline Stages

```
[Ingest] → [Idempotency Check] → [QUEUED] → [PROCESSING]
    → [LLM Extract + Retry] → [Field Preservation] → [Validation]
    → [Confidence Routing] → [Quality Metrics] → [Dual Output Write]
    → [COMPLETED | REVIEW_PENDING | FAILED]
```

### Document Status Lifecycle

```
QUEUED ──▶ PROCESSING ──▶ COMPLETED
                │
                ├──▶ REVIEW_PENDING ──▶ (human corrects) ──▶ COMPLETED
                │
                └──▶ FAILED
```

### DAG Workflow (Invoice Pipeline)

```
         ┌─────────┐
         │  parse  │  (validate payload, fingerprint)
         └────┬────┘
              │
         ┌────▼────┐
         │ extract │  (LLM extraction via ExtractionModule)
         └────┬────┘
              │
         ┌────▼────┐
         │ enrich  │  (vendor lookup, currency normalisation)
         └────┬────┘
     ┌────────┴────────┐
     ▼                 ▼
┌─────────┐   ┌──────────────────┐
│ publish │   │ publish_for_rev- │
│(direct) │   │ iew (queue)      │
└─────────┘   └──────────────────┘
```

---

## Project Structure

```
document-processing-pipeline/
├── src/
│   ├── api.py                  # FastAPI application & routes
│   ├── extraction_module.py    # Core LLM extraction engine
│   ├── workflow_executor.py    # DAG workflow engine
│   ├── review_queue.py         # Human review queue manager
│   ├── monitoring.py           # SLA monitoring & alerting
│   └── infrastructure.py       # Redis + PostgreSQL setup & ORM models
├── ui/                         # React review dashboard
│   ├── src/
│   │   ├── App.tsx             # Main dashboard component
│   │   └── main.tsx
│   ├── package.json
│   └── vite.config.ts
├── configs/
│   ├── extraction_module_schema.yaml  # Field schema & validation rules
│   ├── sla_definitions.yaml           # SLA thresholds & alert config
│   └── dashboard_spec.yaml            # Grafana-compatible dashboard spec
├── docs/
│   ├── module_architecture.md         # Detailed extraction module design
│   ├── workflow_engine_design.md      # DAG engine + parallelism model
│   ├── review_queue_design.md         # Queue data model & API design
│   └── monitoring_runbook.md          # Alert runbook & troubleshooting
├── tests/
│   ├── unit/test_extraction.py        # Extraction module unit tests
│   ├── integration/test_workflow.py   # Workflow executor integration tests
│   ├── performance/test_performance.py # Throughput & latency tests
│   ├── quality/test_data_quality.py   # Output quality & schema tests
│   └── ui/test_ui.py                  # UI/API contract tests
├── requirements.txt
└── conftest.py
```

---

## Prerequisites

- Python 3.11+
- Node.js 18+
- PostgreSQL (this app defaults to port `5431`; PostgreSQL itself usually listens on `5432`)
- Redis (default port `6379`)
- An [Anthropic API key](https://console.anthropic.com/) for LLM extraction
- [Tesseract OCR](https://github.com/tesseract-ocr/tesseract) and [Poppler](https://poppler.freedesktop.org/), for scanned or image-only PDFs. These are system programs that `pip install` does not provide. Add them to your `PATH`, or set `TESSERACT_CMD` and `POPPLER_PATH` (see below). Without them, OCR fails with only a logged warning.

---

## Environment Variables

Create a `.env` file at the project root:

```env
# Anthropic Claude
ANTHROPIC_API_KEY=your_anthropic_api_key_here

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_PORT=5431
POSTGRES_USER=postgres
POSTGRES_PASSWORD=your_password
POSTGRES_DB=postgres

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=0
# Leave blank if no auth. Keep comments on their own line:
# a comment after an empty value is read as the password.
REDIS_PASSWORD=
```

> **Without `ANTHROPIC_API_KEY`, the extractor falls back to mock data.** The only notice is a log warning, and uploaded documents get made-up values (such as vendor "Acme Corp") that look like real extractions.

### Optional Settings

Add any of these to `.env` to override the defaults. Omit the ones you don't need rather than leaving them blank.

| Variable | Default | Purpose |
|---|---|---|
| `ANTHROPIC_MODEL` | unset | Model to try first, before the built-in fallback list in `src/extraction_module.py` |
| `ANTHROPIC_MAX_TOKENS` | `2048` | Maximum tokens in each LLM response |
| `ANTHROPIC_TEMPERATURE` | `0.0` | LLM sampling temperature |
| `REDIS_TTL_SECONDS` | `7776000` (90 days) | Expiry for idempotency records and workflow checkpoints in Redis |
| `POSTGRES_POOL_SIZE` | `10` | SQLAlchemy connection pool size |
| `REVIEW_CLAIM_TIMEOUT_MINUTES` | `30` | Age at which a claimed review item returns to PENDING |
| `TESSERACT_CMD` | unset (uses `PATH`) | Full path to the Tesseract executable |
| `POPPLER_PATH` | unset (uses `PATH`) | Folder containing the Poppler executables |
| `OCR_MIN_TEXT_CHARS` | `60` | OCR runs when a PDF has fewer selectable characters than this |
| `OCR_DPI` | `300` | Resolution used to render pages for OCR |
| `OCR_MAX_PAGES` | `10` | Maximum pages to OCR (`0` for no limit) |

> If Redis is unavailable, the system falls back to an in-memory idempotency store automatically.
> If PostgreSQL is unavailable, the review queue manager disables gracefully.

---

## Setup & Installation

### Backend

```bash
# Create and activate a virtual environment
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS/Linux

# Install dependencies
pip install -r requirements.txt
```

### Frontend

```bash
cd ui
npm install
```

---

## Running the Services

### 1. Start the FastAPI Backend

```bash
uvicorn src.api:app --host 127.0.0.1 --port 8000 --log-level info
```

The API will be available at `http://127.0.0.1:8000`.  
Interactive docs: `http://127.0.0.1:8000/docs`

### 2. Start the React Dashboard

```bash
cd ui
npm run dev
```

The dashboard will be available at `http://localhost:5173`.

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/queue` | List pending review items (supports `?limit=` and `?offset=`) |
| `POST` | `/api/queue/{id}/claim` | Atomically claim an item for review |
| `POST` | `/api/queue/{id}/release` | Release a claimed item back to PENDING |
| `POST` | `/api/queue/{id}/submit` | Submit corrections and mark COMPLETED or REJECTED |
| `GET` | `/api/stats` | Queue statistics and SLA breach metrics |
| `GET` | `/api/health` | System health status and active alert count |
| `POST` | `/api/upload` | Upload a PDF for end-to-end extraction and queueing |
| `GET` | `/api/documents/{id}` | Retrieve a processed document PDF for preview |
| `POST` | `/api/seed` | Add demo items to the review queue (`?count=`, default 10; requires PostgreSQL) |

---

## Testing

```bash
# Run the full test suite
pytest tests/

# Run a specific suite
pytest tests/unit/
pytest tests/integration/
pytest tests/performance/
pytest tests/quality/
pytest tests/ui/
```

The test suite covers:

| Suite | File | Coverage |
|---|---|---|
| Unit | `tests/unit/test_extraction.py` | Idempotency, state machine, field locking, circuit breaker, retry logic |
| Integration | `tests/integration/test_workflow.py` | End-to-end DAG execution, parallel branches, conditional routing |
| Performance | `tests/performance/test_performance.py` | Throughput check against the 4,500 docs/hr design target, using the mock LLM (does not measure real extraction throughput) |
| Quality | `tests/quality/test_data_quality.py` | Output schema validation, confidence scoring |
| UI | `tests/ui/test_ui.py` | API contract tests for the dashboard endpoints |

---

## Configuration

### Field Schema (`configs/extraction_module_schema.yaml`)

Defines the extracted fields, their types, validation rules, confidence thresholds, and whether human corrections should be preserved across reprocessing.

Supported document types: `invoice`, `contract`, `receipt`, `po`

Extracted financial fields include: `invoice_number`, `vendor_name`, `invoice_date`, `due_date`, `currency`, `subtotal`, `tax_amount`, `total_amount`, and more.

### Dashboard Spec (`configs/dashboard_spec.yaml`)

Grafana-compatible panel specifications for monitoring dashboards.

---

## SLA Definitions

The values below are design targets, not measured results. They are listed in `configs/sla_definitions.yaml`, and `src/monitoring.py` applies the same thresholds to whatever metrics are recorded. The API currently records only review queue depth and SLA breach rate.

| Metric | Design target | Severity | Window |
|---|---|---|---|
| P95 processing latency | < 30 seconds | Critical | 5 min |
| Throughput | > 4,500 docs/hour | Warning | 15 min |
| Error rate | < 1% | Critical | 5 min |
| Review queue depth | < 500 items | Warning | 5 min |
| SLA breach rate | < 0.1% | Critical | 1 hour |

Alerts are evaluated on every `record_metrics()` call and deduplicated using an active-alert key set to prevent alert floods.

---

## Design Docs

Detailed design documents are in the `docs/` folder:

| Document | Description |
|---|---|
| [module_architecture.md](docs/module_architecture.md) | Extraction module interface, idempotency strategy, error handling, scalability design |
| [workflow_engine_design.md](docs/workflow_engine_design.md) | DAG structure, parallelism model, rate limiting, fan-out/fan-in semantics |
| [review_queue_design.md](docs/review_queue_design.md) | Queue data model, atomic claim logic, feedback loop to training corpus |
| [monitoring_runbook.md](docs/monitoring_runbook.md) | Alert runbook with troubleshooting steps for each SLA breach scenario |
