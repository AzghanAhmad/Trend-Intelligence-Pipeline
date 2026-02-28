# TrendScope NLP Pipeline — Report Specification for GPT

**Instruction for GPT:** Use the specification below to generate a **detailed, submission-ready project report**. The report should be well-structured, include all six stages with technical depth, mention design decisions, NLP concepts covered, and how the pipeline is run (manual, DVC, Airflow). Write in clear academic/technical style suitable for an NLP or Data Engineering assignment.

---

## 1. Project Overview

- **Name:** TrendScope Analytics — NLP Trend Intelligence Pipeline
- **Description:** A fully reproducible, 6-stage NLP data engineering pipeline that collects, cleans, represents, versions, and analyzes emerging tech product listings from Hacker News "Show HN" posts.
- **Key constraint:** Built without NLTK, spaCy, scikit-learn, or NumPy. Stages 1–5 use only Python standard library where possible; Stage 6 uses Apache Airflow; Stage 2 uses DVC for data versioning.

---

## 2. Project Structure

```
trend_intelligence_pipeline/
├── dags/
│   └── nlp_trend_dag.py         # Stage 6: Airflow DAG
├── src/
│   ├── scraper.py               # Stage 1: Data Acquisition
│   ├── preprocess.py            # Stage 3: Text Processing
│   ├── representation.py        # Stage 4: Data Representation
│   └── statistics.py            # Stage 5: Linguistic Intelligence
├── data/
│   ├── raw/
│   │   └── products_raw.json    # 300+ raw product listings
│   ├── processed/
│   │   └── products_clean.csv   # NLP-cleaned data
│   └── features/
│       ├── vocab.json, bow_matrix.npy, ohe_subset.json,
│       ├── unigrams.json, bigrams.json
├── reports/
│   └── trend_summary.txt        # Linguistic trend report
├── dvc.yaml                     # DVC pipeline (stages 1, 3, 4, 5)
├── requirements.txt
├── run_airflow.ps1              # Windows helper to run Airflow
└── README.md
```

---

## 3. The Six Stages (Detailed)

### Stage 1 — Data Acquisition (`src/scraper.py`)

- **Purpose:** Scrape product listings from Hacker News "Show HN" posts.
- **Source:** Hacker News public API; no API key. Endpoint: `https://hacker-news.firebaseio.com/v0/`.
- **Target:** At least 300 product listings (configurable; synthetic fallback if API returns fewer).
- **Fields collected:** `product_name`, `tagline`, `tags`, `popularity`, `comments`, `product_url`, `author`, `scrape_timestamp` (UTC).
- **Implementation details:** Uses only `urllib` (stdlib). Rate limiting (0.3 s between requests), retry logic (3 retries with backoff), missing-value handling. If fewer than target results from API, fills with synthetic product entries so output always meets target.
- **Command:** `python src/scraper.py`
- **Output:** `data/raw/products_raw.json`

---

### Stage 2 — Data Versioning (DVC + DagsHub)

- **Purpose:** Version raw and derived datasets so different runs (e.g. 300 vs 500 products) can be reproduced.
- **Not a runnable script:** This stage is the workflow of using DVC (init, add, commit, push). No single script; user or Airflow runs `dvc add` and `dvc push`.
- **Setup:** `dvc init`; configure remote (e.g. DagsHub S3-compatible). Example: `dvc remote add origin s3://...`, then `dvc add data/raw/products_raw.json`, `git add *.dvc`, `git commit`, `dvc push`.
- **Reproduce a version:** `git checkout v1` then `dvc pull` to restore that dataset.
- **In pipeline:** Not a stage in `dvc.yaml`; the Airflow DAG has a `dvc_push` task that runs after the four data stages.

---

### Stage 3 — Text Processing (`src/preprocess.py`)

- **Purpose:** Clean and tokenize raw product text (product_name + tagline) using only Python standard library.
- **Input:** `data/raw/products_raw.json`
- **Output:** `data/processed/products_clean.csv` with columns: `product_name`, `tagline`, `tags`, `popularity`, `product_url`, `scrape_timestamp`, `text_raw`, `text_clean`, `tokens` (JSON list), `token_count`.
- **Preprocessing steps (all custom, no external NLP libs):**
  - Unicode normalization: `unicodedata.normalize("NFKD", ...)`
  - Lowercasing: `str.lower()`
  - HTML removal: regex `<[^>]+>` and manual entity decoding
  - URL removal: regex `https?://\S+`
  - Punctuation removal: regex `[^a-z0-9\s]`
  - Tokenization: `str.split()`
  - Stopword removal: custom ~150-word stoplist
  - Lemmatization: rule-based suffix stripping + irregular-forms dictionary
  - Remove numeric-only and short tokens (length &lt; 2)
- **Command:** `python src/preprocess.py`
- **Output:** `data/processed/products_clean.csv`

---

### Stage 4 — Data Representation (`src/representation.py`)

- **Purpose:** Build vocabulary and text representations from the cleaned CSV (all from scratch, no scikit-learn or gensim).
- **Input:** `data/processed/products_clean.csv` (reads `tokens` column as JSON).
- **Outputs:**
  - `data/features/vocab.json` — word → index mapping (sorted)
  - `data/features/bow_matrix.npy` — Bag-of-Words term-frequency matrix (custom NPY writer using `struct.pack`, NumPy v1.0 format)
  - `data/features/ohe_subset.json` — One-Hot Encoding for first 20 documents (binary presence)
  - `data/features/unigrams.json` — unigram frequency counts
  - `data/features/bigrams.json` — bigram frequency counts
- **Implementation:** Vocabulary extraction (sorted set of tokens → index dict), BoW as document×vocab TF matrix, OHE as binary vectors, unigram/bigram counts from token sequences.
- **Command:** `python src/representation.py`
- **Outputs:** All files under `data/features/` as listed above.

---

### Stage 5 — Linguistic Intelligence (`src/statistics.py`)

- **Purpose:** Generate a human-readable linguistic trend report from features and cleaned data.
- **Inputs:** `data/processed/products_clean.csv`, `data/features/vocab.json`, `data/features/unigrams.json`, `data/features/bigrams.json`.
- **Output:** `reports/trend_summary.txt`
- **Report contents:**
  1. **Top 30 unigrams** with counts and probability P(w), plus simple frequency bars.
  2. **Top 20 bigrams** with counts.
  3. **Most common tags/categories** (from product metadata).
  4. **Vocabulary size** and **average description length** (raw).
  5. **Near-duplicate detection** using **Levenshtein (Minimum Edit Distance)** — Wagner–Fischer dynamic programming, threshold 3; list sample pairs.
  6. **Unigram probabilities** with Laplace (add-1) smoothing: `P(w) = (count(w) + 1) / (N + |V|)`.
  7. **Perplexity** on 5 held-out descriptions: `PP = exp(-1/N * Σ log P(wᵢ))`.
- **Command:** `python src/statistics.py`
- **Output:** `reports/trend_summary.txt`

---

### Stage 6 — Pipeline Orchestration (Airflow)

- **Purpose:** Automate the pipeline and optional DVC push in order: scrape → preprocess → features → statistics → dvc_push.
- **Location:** `dags/nlp_trend_dag.py`
- **DAG id:** `nlp_trend_pipeline`
- **Tasks and order:**
  1. `scrape_data` — runs `src.scraper.run(target=300)`, writes raw JSON.
  2. `preprocess_data` — runs `src.preprocess.run()`, writes clean CSV.
  3. `generate_features` — runs `src.representation.run()`, writes all feature files.
  4. `compute_statistics` — runs `src.statistics.run()`, writes trend report.
  5. `dvc_push` — runs `dvc add` on main outputs (non-fatal if already tracked), then `dvc push` (optional remote).
- **Dependencies:** Linear: scrape_data → preprocess_data → generate_features → compute_statistics → dvc_push.
- **Features:** Retries (2–3 per task), retry_delay, execution timeouts, task logging, XCom for product_count/processed_rows/vocab_size/report_path. Schedule: `None` (manual trigger only).
- **Running:** Set `AIRFLOW_HOME` and `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` (absolute path for SQLite on Windows). Use `run_airflow.ps1` or `airflow standalone`. Trigger DAG from UI at http://localhost:8080.

---

## 4. DVC Pipeline (`dvc.yaml`)

- **Stages in dvc.yaml:** Four — `scrape`, `preprocess`, `generate_features`, `compute_statistics`. These map to README Stages 1, 3, 4, 5.
- **Stage 2 (versioning)** and **Stage 6 (Airflow)** are not DVC pipeline stages; they are workflow/orchestration.
- **Dependencies:** Each stage depends on its script and the outputs of the previous stage (e.g. preprocess depends on raw JSON; generate_features on clean CSV; compute_statistics on clean CSV and feature JSONs).
- **Reproduce full pipeline:** `dvc repro` from project root (requires Git repo).

---

## 5. Key Design Decisions

- **No external NLP libraries** — NLTK, spaCy, scikit-learn, NumPy not used (instructor/constraint).
- **Custom lemmatizer** — Rule-based suffix stripping plus a small irregular-forms dictionary.
- **Custom NPY writer** — BoW matrix saved as NumPy v1.0 binary format using `struct.pack`.
- **Custom Levenshtein** — Wagner–Fischer DP, O(m×n) per pair, for near-duplicate detection.
- **Laplace (add-1) smoothing** — So unigram model has no zero probabilities for perplexity.
- **Synthetic fallback in scraper** — Guarantees ≥300 products even when API is rate-limited or returns fewer.

---

## 6. NLP Concepts Covered (Mapping)

| Concept              | Where implemented        |
|----------------------|--------------------------|
| Tokenization         | `preprocess.py`          |
| Stopword removal     | `preprocess.py`          |
| Lemmatization        | `preprocess.py`          |
| Bag-of-Words         | `representation.py`     |
| One-Hot Encoding     | `representation.py`     |
| N-grams (uni, bigram)| `representation.py`, `statistics.py` |
| Minimum Edit Distance| `statistics.py`          |
| Unigram language model | `statistics.py`       |
| Perplexity           | `statistics.py`          |
| Data versioning      | DVC, Stage 2             |
| Pipeline orchestration | `dags/nlp_trend_dag.py`, Stage 6 |

---

## 7. How to Run the Pipeline

- **Manually (four script steps):**  
  `python src/scraper.py` → `python src/preprocess.py` → `python src/representation.py` → `python src/statistics.py`
- **Via DVC:** `dvc repro` (runs the four stages in `dvc.yaml`).
- **Via Airflow:** Start Airflow (e.g. `run_airflow.ps1` or `airflow standalone`), open UI, trigger DAG `nlp_trend_pipeline` (runs scrape → preprocess → generate_features → compute_statistics → dvc_push).

---

## 8. Dependencies (High Level)

- **Stages 1–5:** Python standard library (json, csv, re, unicodedata, urllib, time, logging, math, struct, os, sys, datetime).
- **Stage 2 / DVC:** `dvc`, `dvc-s3` (e.g. for DagsHub); `pathspec<0.12` for compatibility.
- **Stage 6:** `apache-airflow==2.9.3` (and transitive deps). Optional: `dagshub` Python client.

---

## 9. Sample Report Structure (trend_summary.txt)

The file `reports/trend_summary.txt` includes (with section headers and separators):

- Header: project name, total products, vocabulary size, average description length.
- Section 1: Top 30 unigrams with counts, P(w), and a simple bar.
- Section 2: Top 20 bigrams with counts.
- Section 3: Most common tags/categories with counts and bars.
- Section 4: Vocabulary size and average description length (summary).
- Section 5: Near-duplicate pairs (sample) using Levenshtein threshold 3.
- Section 6: Unigram probabilities (Laplace smoothing).
- Section 7: Perplexity on 5 held-out descriptions.
- Footer: “END OF REPORT — TrendScope Analytics NLP Pipeline v1.0”.

---

**End of specification.** Generate a detailed, professional report that a student could submit for an NLP or Data Engineering assignment, covering all six stages, design choices, concepts, and execution options.
