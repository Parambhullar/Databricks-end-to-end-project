from pyspark.sql.window import Window
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.functions import *

class transformation:

    def dedup(self,df:DataFrame,col_list:List,):
        df = df.dropDuplicates(col_list)
        return df
  
    def process_timestamp(self,df):
        df = df.withColumn("modifiedDate",current_timestamp())
        return df