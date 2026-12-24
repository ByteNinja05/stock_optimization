# Stock Optimization API

A FastAPI service that forecasts monthly demand for retail items with a LightGBM
regression model and recommends an optimized stock level for a requested month.

Given an item name and a target month, the API returns the predicted sales for
that month, a recommended stock quantity (predicted sales plus a 20% buffer),
and — when the month already exists in the historical data — the actual sales,
so predictions can be compared against reality.

## Overview

The service was built around order data from a retail catalogue (items,
warehouses, prices and order history stored in MongoDB). Offline preprocessing
scripts flatten the nested order/inventory documents into a single tabular
dataset, which is saved as a pickle file. At startup the API loads that dataset,
aggregates it into monthly sales per item, engineers lag features, and trains a
single global LightGBM model across all items. Predictions are then served over
one REST endpoint.

## Features

- **Monthly demand forecasting** per item using gradient-boosted trees (LightGBM)
- **Optimized stock recommendation** — predicted demand plus a fixed 20% safety buffer
- **Historical comparison** — for months present in the data, the response includes actual sales alongside the prediction
- **Multi-step forecasting** — future months are predicted recursively, feeding each month's prediction back in as history for the next
- **Data preprocessing pipeline** — scripts to flatten nested MongoDB order and inventory documents (items × warehouses) into a modelling-ready table
- **Interactive API docs** via FastAPI's built-in Swagger UI at `/docs`
- **CORS support** for the admin frontend origins the service was built for

## Tech Stack

| Layer | Technology |
|---|---|
| API framework | FastAPI + Uvicorn |
| ML model | LightGBM (`LGBMRegressor`) |
| Data processing | pandas, NumPy |
| Data source | MongoDB (PyMongo; PySpark + MongoDB Spark Connector in the ETL scripts) |
| Configuration | python-decouple (`.env`) |
| Containerisation | Docker (Python 3.9 slim) |

## How It Works

```
MongoDB (deerika.order, deerika.collection_item)
        │  utils/preprocessing.py — flatten nested documents,
        │  merge orders with inventory on item_number
        ▼
Pickle dataset (path set by PICKLE_FILE_PATH)
        │  loaded at API startup
        ▼
Monthly aggregation per item
  monthly_sales  = count of order rows in the month
  warehouse_asp  = mean warehouse ASP (average selling price)
        │
        ▼
Feature engineering (per item, monthly frequency)
  lag_1, lag_2, lag_3  = sales in the previous 1–3 months
  warehouse_asp        = average selling price
        │
        ▼
LightGBM regressor trained on all items ──► POST /stock_opt/stock_prediction
                                              predicted_sales
                                              optimized_stock = predicted × 1.2
                                              actual_sales (historical months)
```

1. **Preprocessing** (`utils/preprocessing.py`) reads the `order` and
   `collection_item` collections, expands each order into one row per
   item–warehouse combination, merges in inventory attributes on `item_number`,
   normalises column names to lowercase, and writes the result to the pickle
   file configured by `PICKLE_FILE_PATH`.
2. **Training** happens once, at application startup
   (`app/router/stock_optimize_api.py`). Order rows are aggregated to monthly
   sales counts and mean ASP per item; missing months are filled with zero
   sales and forward-filled prices; the previous three months' sales become
   lag features. A default-parameter `LGBMRegressor` is trained on all items
   together.
3. **Prediction** for a target month uses the item's last three months of
   sales and its ASP. For months beyond the data, the model forecasts one
   month at a time and appends each prediction to the item's history
   (recursive multi-step forecasting), holding ASP constant at its last
   known value. The recommended stock is `predicted_sales × 1.2`.

## Getting Started

### Prerequisites

- Python 3.9+
- A prepared dataset pickle (see [Configuration](#configuration)) containing
  at least the columns `item_id`, `item_name`, `order_created_at` and
  `warehouse_asp`. The dataset is not included in this repository; generate it
  with the preprocessing script against your own MongoDB instance, or supply
  an equivalent pickle.

### Installation

```bash
git clone https://github.com/ByteNinja05/stock_optimization.git
cd stock_optimization
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

> **Note:** `requirements.txt` does not yet list every package the code
> imports. You will also need:
>
> ```bash
> pip install lightgbm scikit-learn python-dateutil
> ```
>
> (The offline ETL scripts additionally use `pyspark` and `termcolor`.)

### Configuration

Create a `.env` file in the project root:

```env
PICKLE_FILE_PATH=/absolute/path/to/your/dataset.pkl
```

| Variable | Description |
|---|---|
| `PICKLE_FILE_PATH` | Path to the preprocessed order/inventory dataset (pandas pickle) loaded at startup |

### Running the API

The application entry point is `app/main.py`, and it expects to be run from
inside the `app/` directory:

```bash
cd app
python main.py
```

The API starts on `http://localhost:6229`, with interactive documentation at
`http://localhost:6229/docs`.

### Preparing the data (optional)

`utils/preprocessing.py` builds the pickle dataset from MongoDB. It expects a
local MongoDB (`mongodb://localhost:27017/`) with a `deerika` database
containing `order` and `collection_item` collections, plus a local JSON export
of orders. Review and adapt the connection details and file paths at the top
of the script for your environment before running it.

## API Reference

### `POST /stock_opt/stock_prediction`

Predict sales and recommended stock for an item in a given month. The item
name must match the dataset exactly, and the year must fall within the range
covered by the data (up to one year beyond the latest data).

**Request body**

```json
{
  "item_name": "Amul Masti Spiced Butter Milk 200ml",
  "year": 2025,
  "month": 6
}
```

**Response**

```json
{
  "success": true,
  "status": 200,
  "message": "Stock Optimization details fetched !!",
  "data": {
    "item_id": "60f...",
    "item_name": "Amul Masti Spiced Butter Milk 200ml",
    "month": "2025-06",
    "predicted_sales": 142.35,
    "optimized_stock": 170.82,
    "actual_sales": null
  }
}
```

`actual_sales` is populated when the requested month exists in the historical
data and is `null` for future months. Invalid years/months and unknown items
return `success: false` (or a `status` of `404`) with an explanatory message.

## Docker

A `Dockerfile` (Python 3.9 slim) is included. It currently needs two small
fixes before it will build — the install line contains typos
(`ip3 install -r requirempents.txt`) and the exposed port (`6222`) does not
match the application port (`6229`). After correcting those, and making sure
the dataset pickle and `.env` are available to the container:

```bash
docker build -t stock-optimization .
docker run -p 6229:6229 --env-file .env stock-optimization
```

## Project Structure

```
stock_optimization/
├── app/
│   ├── main.py                        # FastAPI app, CORS, Uvicorn entry point (port 6229)
│   └── router/
│       └── stock_optimize_api.py      # Model training at startup + /stock_prediction endpoint
├── utils/
│   ├── preprocessing.py               # MongoDB → flattened, merged dataset → pickle
│   ├── updated.py                     # Standalone CLI version of the forecasting logic
│   ├── utils.py                       # Earlier PySpark/JSON flattening script
│   ├── pyspark_db.py                  # Spark session helper (MongoDB connector)
│   └── db.py                          # Quick pickle sanity check
├── Dockerfile
├── requirements.txt
└── .gitignore
```

## Limitations & Roadmap

- The model trains at import/startup time on a local pickle file; there is no
  persisted model artefact, scheduled retraining, or train/test evaluation yet
  (evaluation imports exist but are unused).
- `monthly_sales` counts order rows (one per item–warehouse combination), not
  units sold, so multi-warehouse items are weighted more heavily.
- The 20% stock buffer is a fixed heuristic rather than a service-level or
  lead-time calculation.
- Features are limited to three monthly lags and ASP — no seasonality,
  promotions, or category-level signals yet.
- The endpoint looks items up by exact name only; lookup by `item_id` exists
  in the CLI version (`utils/updated.py`) but is not exposed over HTTP.
- Planned improvements: complete/pin `requirements.txt`, fix the Dockerfile,
  add request validation with Pydantic models and proper HTTP status codes,
  add model evaluation (e.g. RMSE on a hold-out period), and add tests.

## Author

**Rajbir Singh** ([@ByteNinja05](https://github.com/ByteNinja05))
