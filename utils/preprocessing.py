from pymongo import MongoClient
import pandas as pd
import numpy as np
from datetime import datetime
from dateutil.relativedelta import relativedelta
from pyspark.sql import SparkSession
import json
from bson import ObjectId
from decouple import config


# Connect to MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["deerika"]
collection = db["order"]

# Settings
batch_size = 2000  # Adjust based on your RAM
order_df = pd.DataFrame()  # Empty dataframe to append all chunks

# Use a streaming cursor
cursor = collection.find({})  # Remove _id or adjust projection

batch = []
for idx, doc in enumerate(cursor, 1):
    batch.append(doc)
    
    if idx % batch_size == 0:
        # Convert batch to DataFrame and append
        df_chunk = pd.DataFrame(batch)
        order_df = pd.concat([order_df, df_chunk], ignore_index=True)
        print(f"Loaded {idx} records...")
        batch = []

# Remaining docs
if batch:
    df_chunk = pd.DataFrame(batch)
    order_df = pd.concat([order_df, df_chunk], ignore_index=True)

print(f"Final DataFrame shape: {order_df.shape}")

# Use your full DataFrame
print(order_df.head())
print(order_df.shape)


# Convert ObjectIds to strings
def convert_obj_ids(doc):
    if isinstance(doc, dict):
        return {k: convert_obj_ids(v) for k, v in doc.items()}
    elif isinstance(doc, list):
        return [convert_obj_ids(i) for i in doc]
    elif isinstance(doc, ObjectId):
        return str(doc)
    return doc

def flatten_order(order):
    rows = []

    # Base order info
    base = {
        "order_id": order.get("order_id"),
        "amount": order.get("amount"),
        "order_created_at": order.get("created_at", {}).get("$date") if isinstance(order.get("created_at"), dict) else order.get("created_at"),
        "order_type": order.get("order_type"),
        "overall_status": order.get("overall_status"),
        "order_cancel_reason": order.get("order_cancel", {}).get("reason"),
        "user_name": order.get("user", {}).get("name"),
        "user_mobile": order.get("user", {}).get("mobile")
    }

    # Shipment and items
    items = order.get("shipment_1", {}).get("items", [])
    for item_wrapper in items:
        item = item_wrapper.get("item", {})
        item_data = {
    "item_id": item.get("_id", {}).get("$oid"),
    "item_name": item.get("name"),
    "item_number": item.get("number"),
    "is_active": item.get("is_active"),
    "is_returnable": item.get("is_returnable"),
    "in_offer": item.get("in_offer"),
    "reserved_stock": item.get("reserved_stock"),
    "category_code": item.get("category", {}).get("code"),
    "sub_category_code": item.get("sub_category", {}).get("code"),
    "need_code": item.get("need", {}).get("code"),
    "product_code": item.get("product_group", {}).get("code")
}


        warehouses = item.get("warehouses", [])
        if warehouses:
            for wh in warehouses:
                row = base.copy()
                row.update(item_data)
                row.update({
                    "warehouse_id": wh.get("_id", {}).get("$oid"),
                    "warehouse_code": wh.get("code"),
                    "warehouse_name": wh.get("name"),
                    "warehouse_location": wh.get("location"),
                    "warehouse_is_active": wh.get("is_active"),
                    "warehouse_in_stock": wh.get("in_stock"),
                    "warehouse_available_stock": wh.get("available_stock"),
                    "warehouse_ordered": wh.get("ordered"),
                    "warehouse_MRP": wh.get("MRP"),
                    "warehouse_ASP": wh.get("ASP"),
                })

                rows.append(row)
        else:
            row = base.copy()
            row.update(item_data)
            rows.append(row)

    return rows

# Load from local JSON backup
with open("deerika_order_new1 1.json", "r") as f:
    raw_data = json.load(f)

converted = [convert_obj_ids(doc) for doc in raw_data]

# Flatten all orders and convert to DataFrame
all_flat_rows = []
for order in converted:
    all_flat_rows.extend(flatten_order(order))

# Create DataFrame from flattened data
order_df = pd.DataFrame(all_flat_rows)


# Drop nested/list columns if any sneaked in
for col in order_df.columns:
    if order_df[col].apply(lambda x: isinstance(x, (list, dict))).any():
        print(f"⚠️ Column '{col}' contains list/dict. Dropping...")
        order_df.drop(columns=[col], inplace=True)

# Reset column order (optional)
order_df = order_df.sort_values(by="order_id")
order_df.columns = order_df.columns.str.strip().str.lower().str.replace(' ', '_')
order_df['order_created_at'] = pd.to_datetime(order_df['order_created_at'], errors='coerce')
print(order_df.shape)



#COLLECTIONS

# Connect to MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["deerika"]
collection = db["collection_item"]

# Settings
batch_size = 10000  # Adjust based on your RAM
inventory_df = pd.DataFrame()  # Empty dataframe to append all chunks

# Use a streaming cursor
cursor = collection.find({})  # Remove _id or adjust projection

batch = []
for idx, doc in enumerate(cursor, 1):
    batch.append(doc)
    
    if idx % batch_size == 0:
        # Convert batch to DataFrame and append
        df_chunk = pd.DataFrame(batch)
        inventory_df = pd.concat([inventory_df, df_chunk], ignore_index=True)
        print(f"Loaded {idx} records...")
        batch = []

# Remaining docs
if batch:
    df_chunk = pd.DataFrame(batch)
    inventory_df = pd.concat([inventory_df, df_chunk], ignore_index=True)

print(f"Inventory DataFrame shape: {inventory_df.shape}")



# Convert ObjectIds to strings if needed
def convert_obj_id(value):
    if isinstance(value, dict) and '$oid' in value:
        return str(value['$oid'])
    return str(value)

# Transform item_varient
def transform_item_varient(variants):
    if isinstance(variants, list):
        return [
            {
                "id": str(v.get("_id", "")),
                "name": str(v.get("name", "")),
                "min_weight": str(v.get("min_weight", "")),
                "max_weight": str(v.get("max_weight", "")),
                "fraction": str(v.get("fraction", ""))
            }
            for v in variants
        ]
    return np.nan

# Transform warehouses
def transform_warehouses(wh_list):
    if isinstance(wh_list, list):
        return [
            {
                "id": convert_obj_id(w.get("_id", "")),
                "code": str(w.get("code", "")),
                "name": str(w.get("name", "")),
                "is_active": str(w.get("is_active", "")),
                "reserved_stock": str(w.get("reserved_stock", "")),
                "available_stock": str(w.get("available_stock", "")),
                "MRP": str(w.get("MRP", "")),
                "ASP": str(w.get("ASP", ""))
            }
            for w in wh_list
        ]
    return np.nan

# Build selected DataFrame
df_selected = pd.DataFrame({
    "_id": inventory_df["_id"].apply(convert_obj_id),
    "number": inventory_df["number"],
    "name": inventory_df["name"],
    "description": inventory_df["description"],
    "item_varient_info_kv": inventory_df["item_varient"].apply(transform_item_varient),
    "brand_code": inventory_df["brand"].apply(lambda x: x.get("code") if isinstance(x, dict) else np.nan),
    "category_code": inventory_df["category"].apply(lambda x: x.get("code") if isinstance(x, dict) else np.nan),
    "sub_category_code": inventory_df["sub_category"].apply(lambda x: x.get("code") if isinstance(x, dict) else np.nan),
    "need_code": inventory_df["need"].apply(lambda x: x.get("code") if isinstance(x, dict) else np.nan),
    "product_group_code": inventory_df["product_group"].apply(lambda x: x.get("code") if isinstance(x, dict) else np.nan),
    "reserved_stock": inventory_df["reserved_stock"],
    "created_at": pd.to_datetime(inventory_df["created_at"], errors="coerce"),
    "updated_at": pd.to_datetime(inventory_df["updated_at"], errors="coerce"),
    "class_of_product": inventory_df["class_of_product"],
    "weight": inventory_df["weight"],
    "warehouses_info_kv": inventory_df["warehouses"].apply(transform_warehouses),
})

def convert_row_list_to_dicts(row_list):
    # Ensure it's iterable
    if isinstance(row_list, list):
        return [dict(r.asDict()) if hasattr(r, "asDict") else dict(r) if isinstance(r, dict) else r for r in row_list]
    return row_list

# Apply to both fields
df_selected["item_varient_info_kv"] = df_selected["item_varient_info_kv"].apply(convert_row_list_to_dicts)
df_selected["warehouses_info_kv"] = df_selected["warehouses_info_kv"].apply(convert_row_list_to_dicts)



df_selected.columns = df_selected.columns.str.strip().str.lower().str.replace(' ', '_')
df_selected['created_at'] =pd.to_datetime(df_selected['created_at'], errors='coerce')
df_selected['updated_at'] =pd.to_datetime(df_selected['updated_at'], errors='coerce')



#MERGED
# Step 1: Rename 'number' in df_pandas to avoid conflict before merge
df_pandas_renamed = df_selected.rename(columns={"number": "item_number"})

# Step 2: Drop overlapping columns in `df` to keep versions from `df_pandas_renamed`
overlapping_cols = order_df.columns.intersection(df_pandas_renamed.columns).tolist()
overlapping_cols.remove("item_number")  # Keep item_number for merge
df_cleaned = order_df.drop(columns=overlapping_cols)

# Step 3: Merge
merged_df = pd.merge(df_cleaned, df_pandas_renamed, on="item_number", how="left")
# Remove 'item_name' from merged DataFrame
merged_df['created_at'] = pd.to_datetime(merged_df['created_at'], errors='coerce')
merged_df['updated_at'] = pd.to_datetime(merged_df['updated_at'], errors='coerce')
merged_df=merged_df.rename(columns={"_id":"o_id"})
merged_df = merged_df.drop(columns=["o_id"])

merged_df = merged_df.drop(columns=["warehouses_info_kv"])

def convert_row_list_to_dicts(row_list):
    # Ensure it's iterable
    if isinstance(row_list, list):
        return [dict(r.asDict()) if hasattr(r, "asDict") else dict(r) if isinstance(r, dict) else r for r in row_list]
    return row_list

# Apply to both fields
merged_df["item_varient_info_kv"] = merged_df["item_varient_info_kv"].apply(convert_row_list_to_dicts)
print(merged_df.shape)

# Filter for the specific item and year 2022
'''filtered_df = merged_df[
    (merged_df['item_name'].str.lower() == 'amul masti spiced butter milk 200ml'.lower()) &
    (merged_df['order_created_at'].dt.year == 2022)


# Extract year-month
filtered_df['year_month'] = filtered_df['order_created_at'].dt.to_period('M')

# Count frequency per month
item_monthly_freq = filtered_df.groupby('year_month').size().reset_index(name='frequency')

print(item_monthly_freq)'''



merged_df.to_pickle(config("PICKLE_FILE_PATH"))
