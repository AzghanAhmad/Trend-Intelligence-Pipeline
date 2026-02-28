# TrendScope Analytics — NLP Trend Intelligence Pipeline

A fully reproducible, 6-stage NLP data engineering pipeline that collects,
cleans, represents, versions, and analyzes emerging tech product listings.
**Built entirely from scratch — no NLTK, spaCy, scikit-learn, or NumPy required.**

---

## Project Structure

```
trend_intelligence_pipeline/
├── dags/
│   └── nlp_trend_dag.py         ← Airflow DAG (Stage 6)
├── src/
│   ├── scraper.py               ← Stage 1: Data Acquisition
│   ├── preprocess.py            ← Stage 3: Text Processing
│   ├── representation.py        ← Stage 4: Data Representation
│   └── statistics.py            ← Stage 5: Linguistic Intelligence
├── data/
│   ├── raw/
│   │   └── products_raw.json    ← 300+ raw product listings
│   ├── processed/
│   │   └── products_clean.csv   ← NLP-cleaned data
│   └── features/
│       ├── vocab.json           ← Vocabulary (word → index)
│       ├── bow_matrix.npy       ← Bag-of-Words matrix
│       ├── ohe_subset.json      ← One-Hot Encoding (20 docs)
│       ├── unigrams.json        ← Unigram frequency
│       └── bigrams.json         ← Bigram frequency
├── reports/
│   └── trend_summary.txt        ← Linguistic trend report
├── dvc.yaml                     ← DVC pipeline stages
├── requirements.txt
└── README.md
```

---

## Stage 1 — Data Acquisition (`src/scraper.py`)

- **Source**: Hacker News public API (Show HN posts) — no API key needed
- **Endpoint**: `https://hacker-news.firebaseio.com/v0/`
- **Target**: ≥300 product listings
- **Fields collected**: `product_name`, `tagline`, `tags`, `popularity`,
  `comments`, `product_url`, `author`, `scrape_timestamp (UTC)`
- **Features**: Rate limiting (0.3s), retry logic (3 retries), missing value
  handling, synthetic fallback if API returns < 300 results

```bash
python src/scraper.py
# Output: data/raw/products_raw.json
```

---

## Stage 2 — Data Versioning (DVC + DagsHub)

### Setup DVC

```bash
# Initialize DVC in project root
dvc init
git add .dvc .dvcignore
git commit -m "Initialize DVC"
```

### Configure DagsHub Remote

```bash
# Replace with your DagsHub username and repo name
dvc remote add origin s3://dvc
dvc remote modify origin endpointurl https://dagshub.com/<username>/<repo>.s3
dvc remote modify origin --local access_key_id     <your_dagshub_token>
dvc remote modify origin --local secret_access_key <your_dagshub_token>
dvc remote default origin
```

### Version v1 (300 products)

```bash
python src/scraper.py            # collect 300 products
dvc add data/raw/products_raw.json
git add data/raw/products_raw.json.dvc .gitignore
git commit -m "Dataset v1: 300 products"
git tag v1
dvc push
```

### Version v2 (500 products)

```bash
# Edit scraper.py: TARGET = 500 (or pass argument)
python src/scraper.py
dvc add data/raw/products_raw.json
git add data/raw/products_raw.json.dvc
git commit -m "Dataset v2: 500 products"
git tag v2
dvc push
```

### Reproduce any version

```bash
git checkout v1
dvc pull          # restores the v1 dataset automatically
```

---

## Stage 3 — Text Processing (`src/preprocess.py`)

### Preprocessing Pipeline (all custom, no libraries)

| Step | Implementation |
|---|---|
| Unicode normalization | `unicodedata.normalize("NFKD", ...)` |
| Lowercasing | `str.lower()` |
| HTML removal | Regex `<[^>]+>` + manual entity decoding |
| URL removal | Regex `https?://\S+` |
| Punctuation removal | Regex `[^a-z0-9\s]` |
| Tokenization | `str.split()` |
| Stopword removal | 150-word custom stoplist |
| Lemmatization | Rule-based suffix stripping + irregular dict |
| Remove numeric tokens | `str.isdigit()` |
| Remove short tokens | `len(token) < 2` |

```bash
python src/preprocess.py
# Output: data/processed/products_clean.csv
# Columns: text_raw, text_clean, tokens, token_count, ...
```

---

## Stage 4 — Data Representation (`src/representation.py`)

All representations implemented **from scratch**:

1. **Vocabulary Extraction** — sorted word→index dict  
2. **One-Hot Encoding** — binary presence vector (20-doc subset)  
3. **Bag-of-Words Matrix** — term-frequency matrix, saved as `.npy` (custom NPY writer)  
4. **Unigram Frequency Distribution** — sorted word counts  
5. **Bigram Frequency Distribution** — sorted consecutive pair counts

```bash
python src/representation.py
# Outputs: data/features/{vocab.json, bow_matrix.npy, ohe_subset.json,
#                          unigrams.json, bigrams.json}
```

---

## Stage 5 — Linguistic Intelligence (`src/statistics.py`)

Generates `reports/trend_summary.txt` containing:

1. **Top 30 unigrams** with counts and frequency bars
2. **Top 20 bigrams** with counts
3. **Most common tags/categories**
4. **Vocabulary size** and **average description length**
5. **Near-duplicate detection** using **Levenshtein (Minimum Edit Distance)**  
   — Wagner-Fischer DP algorithm, threshold = 3
6. **Unigram probabilities** with Laplace (add-1) smoothing  
   `P(w) = (count(w) + 1) / (N + |V|)`
7. **Perplexity** on 5 held-out descriptions  
   `PP = exp(-1/N * Σ log P(wᵢ))`

```bash
python src/statistics.py
# Output: reports/trend_summary.txt
```

---

## Stage 6 — Airflow Pipeline (TrendScope)

This folder contains the **TrendScope NLP pipeline** DAG for Apache Airflow.

### DAG: `nlp_trend_pipeline`

| Task               | Description                                      |
|--------------------|--------------------------------------------------|
| `scrape_data`      | Scrape product listings from Hacker News Show HN |
| `preprocess_data`  | Clean and tokenize raw data → `products_clean.csv` |
| `generate_features`| Build vocab, BoW, unigrams, bigrams              |
| `compute_statistics`| Generate `reports/trend_summary.txt`            |
| `dvc_push`         | Version outputs with DVC and push to remote      |

**Dependencies:**  
`scrape_data` → `preprocess_data` → `generate_features` → `compute_statistics` → `dvc_push`

**Features:** retries (2–3 per task), task logging, execution timeouts, **manual trigger only** (`schedule=None`).

---

### Running the pipeline

#### 1. Point Airflow at this project

Set Airflow’s DAGs folder to this project’s `dags` directory. For example in `airflow.cfg` or env:

```bash
export AIRFLOW__CORE__DAGS_FOLDER="D:/8th Semester/.../trend_intelligence_pipeline/trend_intelligence_pipeline/dags"
```

Or run the scheduler from the **project root** (parent of `dags/`) and set:

```bash
export AIRFLOW__CORE__DAGS_FOLDER="%CD%/dags"
```

Ensure the **project root** (the directory that contains `src/`, `data/`, `dvc.yaml`) is the same as the parent of `dags/`, so that DAG code can resolve `PROJECT_ROOT` correctly.

#### 2. Start Airflow

```bash
# From project root, with venv activated
airflow standalone
# Or: airflow webserver & airflow scheduler
```

#### 3. Trigger the DAG manually

1. Open the Airflow UI (e.g. http://localhost:8080).
2. Find the DAG **nlp_trend_pipeline**.
3. Turn the DAG **ON** (toggle if needed).
4. Click **Trigger DAG** (play button) to run the pipeline once.

Runs are manual only; for a scheduled run set `schedule` in the DAG to e.g. `"@daily"`.

---

### Optional: DVC remote

The `dvc_push` task runs `dvc push`. To push to a remote (e.g. DagsHub), configure it first:

```bash
dvc remote add -d origin <your-remote-url>
```

If no remote is configured, `dvc push` will log a warning but the task will still succeed.

---

## Six Stages Overview

| Stage | Name | Script / Tool | In `dvc.yaml`? | Output / Purpose |
|-------|------|----------------|-----------------|------------------|
| **1** | Data Acquisition | `src/scraper.py` | ✅ `scrape` | `data/raw/products_raw.json` |
| **2** | Data Versioning | DVC (`dvc add`, `dvc push`) | — | Version datasets; no pipeline stage |
| **3** | Text Processing | `src/preprocess.py` | ✅ `preprocess` | `data/processed/products_clean.csv` |
| **4** | Data Representation | `src/representation.py` | ✅ `generate_features` | `data/features/*` (vocab, BoW, unigrams, bigrams) |
| **5** | Linguistic Intelligence | `src/statistics.py` | ✅ `compute_statistics` | `reports/trend_summary.txt` |
| **6** | Pipeline Orchestration | Airflow DAG `dags/nlp_trend_dag.py` | — | Runs 1→3→4→5 then `dvc_push` |

**Summary:** Stages 1, 3, 4, 5 are the four DVC pipeline stages in `dvc.yaml`. Stage 2 is DVC usage (versioning); Stage 6 is Airflow (orchestration).

---

## Running the Full Pipeline Manually

```bash
# Step 1: Collect data (Stage 1)
python src/scraper.py

# Step 2: Clean & tokenize (Stage 3)
python src/preprocess.py

# Step 3: Build representations (Stage 4)
python src/representation.py

# Step 4: Generate report (Stage 5)
python src/statistics.py
```

Or via DVC (runs stages 1, 3, 4, 5 from `dvc.yaml`):

```bash
dvc repro          # runs all stages defined in dvc.yaml
```

---

## Key Design Decisions

- **No external NLP libraries** — NLTK, spaCy, scikit-learn are NOT used
- **Custom lemmatizer** — rule-based suffix stripping with irregular forms dict
- **Custom NPY writer** — `struct.pack` implements NumPy v1.0 binary format
- **Custom Levenshtein** — Wagner-Fischer DP, O(m×n) per pair
- **Laplace smoothing** — prevents zero probabilities in perplexity calc
- **Synthetic fallback** — ensures ≥300 entries even if API is rate-limited

---

## NLP Concepts Covered

| Concept | Location |
|---|---|
| Tokenization | `preprocess.py` |
| Stopword Removal | `preprocess.py` |
| Lemmatization | `preprocess.py` |
| Bag-of-Words | `representation.py` |
| One-Hot Encoding | `representation.py` |
| N-grams (Unigram, Bigram) | `representation.py`, `statistics.py` |
| Minimum Edit Distance | `statistics.py` |
| Unigram Language Model | `statistics.py` |
| Perplexity | `statistics.py` |
| Data Versioning | `dvc.yaml`, Stage 2 |
| Pipeline Orchestration | `dags/nlp_trend_dag.py` |