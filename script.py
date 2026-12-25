# covid_analysis.py
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (SparkSession.builder
         .appName("covid19-analysis")
         .getOrCreate())

FILES_PATH = "file:////opt/spark/tmp/input"

input_file = os.path.join(FILES_PATH, "covid-data.csv")

df = (spark.read
      .option("header", True)
      .option("inferSchema", True)
      .csv(input_file)
      .withColumn("date", F.to_date("date", "yyyy-MM-dd")))


# --- Задача 1 ---
print("=== Task 1 ===")
w = Window.partitionBy("iso_code").orderBy(F.col("date").desc())
task1 = (df
    .filter(F.col("date") <= F.lit("2021-03-31").cast("date"))
    .filter(F.col("total_cases").isNotNull() & F.col("population").isNotNull())
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .withColumn("percent_sick",
                F.round(F.col("total_cases") / F.col("population") * 100, 4))
    .select("iso_code", F.col("location").alias("country"), "percent_sick")
    .orderBy(F.col("percent_sick").desc())
    .limit(15))
task1.show()
task1.write.mode("overwrite").csv("output/task1", header=True)


# --- Задача 2 ---
top10 = (df
    .filter((F.col("date") >= start) & (F.col("date") <= end))
    .filter(F.col("new_cases").isNotNull())
    .filter(~F.col("iso_code").contains("_"))
    .groupBy("iso_code", "location")
    .agg(F.sum("new_cases").alias("new_cases_week"))
    .orderBy(F.col("new_cases_week").desc())
    .limit(10)
    .collect())

task2 = spark.createDataFrame(
    [(i + 1, r["location"], r["new_cases_week"]) for i, r in enumerate(top10)],
    ["rank", "country", "new_cases_week"]
)

task2.show()
task2.write.mode("overwrite").csv("output/task3", header=True)

# --- Задача 3 ---
start = F.lit("2021-03-29").cast("date")
end   = F.lit("2021-03-31").cast("date")

ru = (df
    .filter(F.col("location") == "Russia")
    .filter((F.col("date") >= start) & (F.col("date") <= end))
    .select("date", "new_cases")
)

# partitionBy(F.lit(1)) — косметически убирает WARN WindowExec,
# для одной страны данные и так в одной группе
w_ru = Window.partitionBy(F.lit(1)).orderBy("date")

task3 = (ru
    .withColumn("prev", F.lag("new_cases", 1).over(w_ru))
    .withColumn("delta", F.col("new_cases") - F.col("prev"))
    .select(
        F.col("date"),
        F.col("prev").alias("new_cases_yesterday"),
        F.col("new_cases").alias("new_cases_today"),
        "delta"
    )
    .orderBy("date")
)
task3.show()
task3.write.mode("overwrite").csv("output/task3", header=True)

spark.stop()