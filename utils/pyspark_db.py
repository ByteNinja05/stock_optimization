from pyspark.sql import SparkSession
 
def create_spark_session():
    try:
        spark = SparkSession.builder \
            .appName("myApp") \
            .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0") \
            .getOrCreate()
        return spark
 
    except Exception as e:
        print("-----> Exception in pyspark db: ", str(e))
 