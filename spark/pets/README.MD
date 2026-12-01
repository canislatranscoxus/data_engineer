![](doc/images/architecture.drawio.svg)


## Overview
An end-to-end Batch data pipeline designed to inspect data, apply a set of validation rules and classify the rows. Where clean data is routed to a production datawarehouse, while records that fail validation are sent to a "dead-letter queue" (DLQ) for inspection and remediation. Then, clean data can be explored and analyzed by the Data Science team via python notebooks.


---

## Architecture & Data Flow

1. **Input data (CSV files):** In this scenario we expect csv files in the input folder. This scenario simulates we receive files every day by our source provider.  
2. **Load data (Pyspark):** A pyspark class load the csv file to a dataframe.
3. **Validation rules (Pysapark):** : A set of validation rules are applied to dataframe and classify data as clean or error data.
4. **Data Classification (Pyspark):** Flagged `clean` records are isolated and exported to **Production datawarehouse**, and record flaaged as `errors` records are sent to a DLQ ( Dead Letter Queue ) for latter analysis. 
5. **Clean Data exploration (Python Notebooks):** The Data Scientists Team can explore clean data, execute statistics, and create some visualizations via python notebooks.

### Why This Architecture?
* **Separation of Clean vs. Erroneous Reads:** Having clean data allow to Quality results, perform better exploration and understanding, also getting true positives when applying AI and Machine Learning algorithms.
* **Errors and Dirty Data:** Engineers and business team can address with source provider which files have errors, how many, and ensure data came cleaner and not corrupted next time. 

---

## Tech Stack
* **Cloud & Data:** Pyspark, Jupyter notebooks, Python
* **Application & Language:** Python 3.11+, pySQL, plotly, pytest

---

## Getting Started

### Prerequisites
* Just download the repository, code, sample data, test, documentation is there. 
* Or run from a docker container. 
* Python 3.11+

### 1. Clone & Install Dependencies

```bash
git clone https://github.com/canislatranscoxus/validate-data-quality-pipeline.git
cd validate-data-quality-pipeline
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```