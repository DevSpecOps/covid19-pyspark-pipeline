# COVID-19 Epidemiological Monitoring Pipeline (PySpark)

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Jupyter](https://img.shields.io/badge/Jupyter-Notebook-F37626?logo=jupyter&logoColor=white)](https://jupyter.org/)
[![Parquet](https://img.shields.io/badge/Storage-Apache%20Parquet-50ABF1)](https://parquet.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](https://opensource.org/licenses/MIT)
[![Code License](https://img.shields.io/badge/Code%20License-MIT-green.svg)](#license--attribution)

Final project for the **Big Data Infrastructure** course.  
An end-to-end distributed data engineering and analytics pipeline built with **PySpark** and **Spark SQL** for cleaning, data quality auditing, querying, and visualizing **tabular clinical & demographic metadata** (`metadata.csv`) of COVID-19 and pneumonia patients.

> **Scope Note:** This project focuses strictly on **tabular metadata processing and epidemiological SQL analytics** (`metadata.csv`, 950 rows × 30 columns) rather than computer vision / raw image processing.

---

## Data Source

- **Dataset:** `metadata.csv` from the open-source [IEEE8023 COVID-19 Chest X-Ray Dataset] repository (`https://github.com/ieee8023/covid-chestxray-dataset/tree/master`).
- **Raw Dimensions:** 950 records × 30 clinical, demographic, and imaging-projection attributes.
- **Cleaned Analytical Dataset:** 866 valid records across 465 unique patients.

---

## Project Structure

```text
covid19-pyspark-pipeline/
├── analysis.ipynb                   # Main PySpark & Spark SQL analytical notebook (with saved outputs)
├── presentation.pdf                 # 3-slide executive presentation (Architecture, Key Stats, Findings)
├── README.md                        # Project documentation and setup guide
├── requirements.txt                 # Pinned Python dependencies
├── LICENSE                          # MIT License for pipeline code and documentation
├── metadata.csv                     # Local copy of the source tabular dataset (with auto-download fallback)
├── .gitignore                       # Git exclusion rules
└── output/
    ├── null_profile_all_columns.csv # Complete missing-value audit across all 30 columns
    ├── covid_clean_parquet/         # Partitioned Apache Parquet dataset (partitionBy="modality", generated locally)
    └── viz/                         # Exported analytical charts (PNG)
```

---

## Quick Start

1. Ensure **Java (JDK 11 or 17)** and **Python 3.10+** are installed.
2. Clone the repository, create a virtual environment, and install dependencies:
   ```bash
   git clone https://github.com/DevSpecOps/covid19-pyspark-pipeline.git
   cd covid19-pyspark-pipeline

   python -m venv venv

   # Windows (PowerShell):
   .\venv\Scripts\Activate.ps1

   # Windows (CMD):
   venv\Scripts\activate.bat

   # Linux / macOS:
   source venv/bin/activate

   pip install -r requirements.txt
   ```
3. Launch Jupyter Notebook and run all cells (`Kernel -> Restart & Run All`):
   ```bash
   jupyter notebook analysis.ipynb
   ```
   > **Cross-platform reproducibility:** On **Windows**, the notebook automatically configures `HADOOP_HOME` (fetching `winutils.exe` and `hadoop.dll` into `.hadoop/bin`). If `metadata.csv` is absent locally, it is automatically downloaded from the official repository.

---

## Pipeline Architecture & Key Features

1. **Deterministic Ingestion (`StructType`):** Explicit schema enforcement on `metadata.csv` (950 rows × 30 columns) with `multiLine=True` and quote escaping to handle multi-line clinical notes.
2. **Data Quality & Cleaning:**
   - Full missing-value audit across all 30 columns exported to `output/null_profile_all_columns.csv`.
   - Case-insensitive filtering of sentinel labels (`todo`: 83, `Unknown`: 1) and removal of the malformed CSV spillover column (`Unnamed: 29`).
   - Heuristic Fahrenheit-to-Celsius conversion for `temperature > 50` with an explicit audit flag (`temp_assumed_f`).
   - Physiological range validation for `pO2_saturation` (`50–100%`), nullifying 27 out-of-range outliers into `pO2_clean` without discarding valid patient metadata.
   - Strict separation of full dates (`date_parsed`, 104 records, including `d MMMM yyyy` and `MM/dd/yy` formats), year-only entries (`date_year_only`, 464 records), and incomplete dates (10 records lacking day or year) to prevent artificial January spikes.
3. **PySpark User-Defined Functions (UDFs):**
   - `unify_diagnosis` — normalizes 25 raw finding strings into 5 observed classes (`COVID-19`, `Pneumonia`, `No Finding`, `Tuberculosis`, `SARS`) plus an `Other` fallback.
   - `categorize_age` — segments patients into `<18`, `18-29`, `30-44`, `45-59`, `60-74`, `75+`, and `Unknown`.
4. **Spark SQL Analytics (5 Queries):**
   - Diagnosis summary (`COUNT`, `COUNT(DISTINCT patientid)`, observed `AVG(age)` and `STDDEV(age)`).
   - Gender breakdown per diagnosis using window functions (`SUM(COUNT(*)) OVER (PARTITION BY diagnosis)`).
   - Top-3 oldest **unique patients** per diagnosis (`GROUP BY diagnosis, patientid` + `ROW_NUMBER()`).
   - Temporal trends: monthly breakdown for full dates alongside a separate year-only summary.
   - Imaging view projection (`PA`, `AP`, `AP Supine`, `L`, `Axial`, `Coronal`, `AP Erect`) cross-tabulated by diagnosis.
5. **Columnar Storage & Verification:** Filters high-risk `COVID-19` records with observed age `50+` (305 records / 161 unique patients) and persists the cleaned 866-row dataset to **Apache Parquet** (`partitionBy("modality")`) with Spark read-back verification.

---

## Key Analytical Findings

- **Diagnosis Breakdown:** `COVID-19` accounts for **67.4%** of cleaned records (584 / 866 across 321 unique patients), followed by `Pneumonia` (26.1%, 226 records).
- **Demographics:** Males represent **59.2%** of COVID-19 records (346 / 584). Overall median observed age is **54.0 years**, while mean observed age in COVID-19 is **56.3 years** (+7.4 years higher than non-COVID pneumonia). **67.8%** of COVID-19 records with known age (305 / 450; 161 unique patients) belong to the **50+** risk group.
- **Imaging Projections:** `PA` is the most frequent view (**38.3%**, 332 records), while `AP Supine` (162 records) is strongly associated with COVID-19 (**84.0%**, 136 / 162).

---

## Analytical Visualizations

| Missing-Value Audit (30 Columns) | Diagnosis Distribution |
| :---: | :---: |
| ![Missing-Value Audit](output/viz/00_nulls.png) | ![Diagnosis Distribution](output/viz/01_pie_diagnosis.png) |

| Age Group Distribution | Monthly Study Dynamics |
| :---: | :---: |
| ![Age Group Distribution](output/viz/02_bar_age_groups.png) | ![Monthly Dynamics](output/viz/03_line_temporal.png) |

| Diagnosis vs. Imaging View |
| :---: |
| ![Diagnosis vs View](output/viz/04_heatmap_view_diagnosis.png) |

---

## License & Attribution

- **Pipeline Code & Documentation:** Released under the [MIT License](LICENSE).
- **Source Dataset (`metadata.csv`):** Provided by [IEEE8023 COVID-19 Chest X-Ray Dataset] (`https://github.com/ieee8023/covid-chestxray-dataset/tree/master`) under the [Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International (CC BY-NC-SA 4.0)](https://creativecommons.org) license.
