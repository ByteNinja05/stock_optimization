from fastapi import APIRouter, Request
from pymongo import MongoClient
import pandas as pd
import numpy as np
import lightgbm as lgb
from datetime import datetime
from dateutil.relativedelta import relativedelta
from pyspark.sql import SparkSession
import json
from bson import ObjectId
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error
from decouple import config

router = APIRouter(
    prefix='/stock_opt',
    tags=['stock_opt']
)

try:
    # Load the DataFrame from pickle
    final_df = pd.read_pickle(config('PICKLE_FILE_PATH'))
    final_df['order_created_at'] = pd.to_datetime(final_df['order_created_at'], errors='coerce')
    final_df['year_month'] = final_df['order_created_at'].dt.to_period('M').dt.to_timestamp()
    final_df['item_name'] = final_df['item_name'].astype(str)

    # Aggregate monthly sales and average price
    agg_df = final_df.groupby(['item_id', 'item_name', 'year_month']).agg({
        'order_created_at': 'count',
        'warehouse_asp': 'mean'
    }).rename(columns={'order_created_at': 'monthly_sales'}).reset_index()

    # Prepare modeling dataset
    records = []
    for item_id in agg_df['item_id'].unique():
        item_data = agg_df[agg_df['item_id'] == item_id].copy()
        item_data = item_data.sort_values('year_month').drop_duplicates(subset='year_month')
        item_data = item_data.set_index('year_month').asfreq('MS')
        item_data['monthly_sales'] = item_data['monthly_sales'].fillna(0)
        item_data['warehouse_asp'] = item_data['warehouse_asp'].ffill()  # updated here ✅

        item_data['lag_1'] = item_data['monthly_sales'].shift(1)
        item_data['lag_2'] = item_data['monthly_sales'].shift(2)
        item_data['lag_3'] = item_data['monthly_sales'].shift(3)

        item_data = item_data.dropna().reset_index()
        if item_data.empty:
            continue

        item_data['item_id'] = item_id
        item_data['item_name'] = item_data['item_name'].iloc[0]
        records.append(item_data)

    model_data = pd.concat(records)
    features = ['lag_1', 'lag_2', 'lag_3', 'warehouse_asp']
    target = 'monthly_sales'

    X_train = model_data[features]
    y_train = model_data[target]

    model = lgb.LGBMRegressor()
    model.fit(X_train, y_train)

except Exception as e:
    print("Error in model training: ", str(e))

# Function to predict for single target month
def predict_single_month(filter_key, filter_value, target_month):
    try:
        target_month = pd.to_datetime(target_month)

        item_history = agg_df[agg_df[filter_key] == filter_value].copy()
        if item_history.empty:
            print("Item not found.")
            return None

        item_history = item_history.sort_values('year_month').drop_duplicates(subset='year_month')
        item_history = item_history.set_index('year_month').asfreq('MS')
        item_history['monthly_sales'] = item_history['monthly_sales'].fillna(0)
        item_history['warehouse_asp'] = item_history['warehouse_asp'].fillna(method='ffill')

        if target_month in item_history.index:
            known_sales = item_history.loc[target_month, 'monthly_sales']
            lags = [
                item_history['monthly_sales'].shift(1).loc[target_month],
                item_history['monthly_sales'].shift(2).loc[target_month],
                item_history['monthly_sales'].shift(3).loc[target_month]
            ]
            asp = item_history['warehouse_asp'].loc[target_month]

            input_features = pd.DataFrame([{
                'lag_1': lags[0],
                'lag_2': lags[1],
                'lag_3': lags[2],
                'warehouse_asp': asp
            }])

            predicted_sales = model.predict(input_features)[0]
            optimized_stock = predicted_sales * 1.2

            print("Before mid return", "item id: ", item_history['item_id'].iloc[0], " item name: " , item_history['item_name'].iloc[0], "month: ", target_month, " predicted sales: ", predicted_sales, " opt stock: ", optimized_stock, " act sales: ", known_sales)
            # final_response = {
            #     'item_id': str(item_history['item_id'].iloc[0]),
            #     'item_name': item_history['item_name'].iloc[0],
            #     'month': target_month.strftime('%Y-%m'),
            #     'predicted_sales': round(predicted_sales, 2),
            #     'optimized_stock': round(optimized_stock, 2),
            #     'actual_sales': round(known_sales, 2)
            # }

            final_response = {
                'item_id': str(item_history['item_id'].iloc[0]),
                'item_name': str(item_history['item_name'].iloc[0]),
                'month': target_month.strftime('%Y-%m'),
                'predicted_sales': float(round(predicted_sales, 2)),
                'optimized_stock': float(round(optimized_stock, 2)),
                'actual_sales': float(round(known_sales, 2)) if known_sales is not None else None

            }
            # final_response = json.dumps(final_response)
            return final_response
        print("After mid return")

        last_known_month = item_history.dropna(subset=['monthly_sales']).index.max()
        while last_known_month < target_month:
            lags = [
                item_history['monthly_sales'].iloc[-1],
                item_history['monthly_sales'].iloc[-2] if len(item_history) > 1 else 0,
                item_history['monthly_sales'].iloc[-3] if len(item_history) > 2 else 0
            ]
            asp = item_history['warehouse_asp'].iloc[-1]

            input_features = pd.DataFrame([{
                'lag_1': lags[0],
                'lag_2': lags[1],
                'lag_3': lags[2],
                'warehouse_asp': asp
            }])

            predicted_sales = model.predict(input_features)[0]
            next_month = last_known_month + relativedelta(months=1)

            item_history.loc[next_month] = {
                'item_id': item_history['item_id'].iloc[0],
                'item_name': item_history['item_name'].iloc[0],
                'monthly_sales': predicted_sales,
                'warehouse_asp': asp
            }
            last_known_month = next_month

        final_pred = item_history.loc[target_month, 'monthly_sales']
        print("Reached End!!!!")
        return {
            'item_id': item_history['item_id'].iloc[0],
            'item_name': item_history['item_name'].iloc[0],
            'month': target_month.strftime('%Y-%m'),
            'predicted_sales': round(final_pred, 2),
            'optimized_stock': round(final_pred * 1.2, 2),
            'actual_sales': None
        }
    
    except Exception as e:
        return {
            "success": False,
            "status": 500,
            "data": [],
            "message": str(e)
        }

@router.post("/stock_prediction")
async def stock_prediction(request: Request):
    try:
        payload = await request.json()
        input_item_name = payload["item_name"]
        year = payload["year"]
        month = payload["month"]

        min_year = agg_df['year_month'].min().year
        max_year = agg_df['year_month'].max().year + 1

        if year < min_year or year > max_year:
            return {
                "success": False,
                "status": 404,
                "data": [],
                "message": "Invalid Year selected !"
            }
        
        elif month < 1 or month > 12:
            return {
                    "success": False,
                    "status": 404,
                    "data": [],
                    "message": "Invalid Month !"
                }
        
        target_month = datetime(year, month, 1).strftime('%Y-%m')
        result = predict_single_month("item_name", input_item_name , target_month)

        if result:
            return {
                "success": True,
                "status": 200,
                "message": "Stock Optimization details fetched !!",
                "data": result
            }
        
        else:
            return {
                "success": True,
                "status": 404,
                "message": "Unable to fetch stock optimization details !!",
                "data": result
            }

    except Exception as e:
        return {
            "success": False,
            "status": 500,
            "data": [],
            "message": str(e)
        }
