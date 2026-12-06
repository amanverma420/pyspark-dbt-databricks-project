from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import col, concat_ws, row_number, current_timestamp
from delta.tables import DeltaTable


class transformation:
    def dedup(self, df: DataFrame, dedup_cols: List[str], cdc: str) -> DataFrame:
        df = df.withColumn(
            "dedupKey",
            concat_ws("||", *[col(c).cast("string") for c in dedup_cols]),
        )
        window_spec = Window.partitionBy("dedupKey").orderBy(col(cdc).desc())
        df = (
            df.withColumn("dedupCounts", row_number().over(window_spec))
            .filter(col("dedupCounts") == 1)
            .drop("dedupKey", "dedupCounts")
        )
        return df

    def process_timestamp(self, df: DataFrame) -> DataFrame:
        return df.withColumn("process_timestamp", current_timestamp())

    def upsert(self, df: DataFrame, key_cols: List[str], table: str, cdc: str):
        merge_condition = " AND ".join(f"src.{k} = trg.{k}" for k in key_cols)
        dlt_obj = DeltaTable.forName(df.sparkSession, table)
        (
            dlt_obj.alias("trg")
            .merge(df.alias("src"), merge_condition)
            .whenMatchedUpdateAll(condition=f"src.{cdc} >= trg.{cdc}")
            .whenNotMatchedInsertAll()
            .execute()
        )
        return 1
