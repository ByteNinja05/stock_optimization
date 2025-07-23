from pyspark.sql import SparkSession
import pandas as pd
import json
from bson import ObjectId
from termcolor import colored
from decouple import config

# Start Spark session
spark = SparkSession.builder \
    .appName("myApp") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0") \
    .getOrCreate()

# Read MongoDB collection
df_spark = spark.read.format("mongodb") \
    .option("database", "deerika") \
    .option("collection", "order") \
    .load()

# Convert to Pandas
df = df_spark.toPandas()

# Convert ObjectIds to strings
def convert_obj_ids(doc):
    if isinstance(doc, dict):
        return {k: convert_obj_ids(v) for k, v in doc.items()}
    elif isinstance(doc, list):
        return [convert_obj_ids(i) for i in doc]
    elif isinstance(doc, ObjectId):
        return str(doc)
    return doc

# Expand each item-warehouse combo into a flat row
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

# Flatten all orders
all_flat_rows = []
for order in converted:
    all_flat_rows.extend(flatten_order(order))

# Final DataFrame
df = pd.DataFrame(all_flat_rows)

# Drop nested/list columns if any sneaked in
for col in df.columns:
    if df[col].apply(lambda x: isinstance(x, (list, dict))).any():
        print(f"⚠️ Column '{col}' contains list/dict. Dropping...")
        df.drop(columns=[col], inplace=True)

# Reset column order (optional)
df = df.sort_values(by="order_id")

# Final Checks
print(type(df))
print("Number of rows and columns:", df.shape)
print(df['item_id'].head())


print(df.dtypes)
print(colored("\nNumerical Description:\n", 'blue', attrs=['bold']))
print(df.describe())
print(colored("\nCategorical Description:\n", 'blue', attrs=['bold']))
print(df.describe(include=object).T)
# View a few sample item_ids
print(df['item_id'].dropna().unique()[:5])

# Confirm all item_ids are strings
print(df['item_id'].apply(type).value_counts())

# Save to Pickle
df.to_pickle(config("PICKLE_FILE_PATH"))
