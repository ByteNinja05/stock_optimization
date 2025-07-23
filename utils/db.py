from decouple import config
import pandas as pd

# Load the DataFrame from the pickle file
order_df = pd.read_pickle(config('PICKLE_FILE_PATH'))

# Now you can use it
print(order_df.head())
