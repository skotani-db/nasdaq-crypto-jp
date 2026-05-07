# Databricks notebook source
# MAGIC %md
# MAGIC # 探索的データ分析
# MAGIC Nasdaq の Digital Assets Market Data スイートで利用可能な 2 つのテーブル（気配値上位（BBO）と板情報（OB 更新））を分析します。それぞれのデータ量は 3 テラバイトと 30 テラバイト超です。これほどの大量データを扱う前に、その構造とスキーマを基本的に理解しておくことが重要です。本ノートブックでは、このスケールで効率的に適用できる基本的な探索的データ分析と可視化手法（[mplfinance](https://pypi.org/project/mplfinance/) パッケージを使用）を紹介します。

# COMMAND ----------

# MAGIC %pip install mplfinance

# COMMAND ----------

import mplfinance as mpf
import pandas as pd
from datetime import datetime
import datetime as dt
from functools import reduce

# 環境変数を使用
from os import environ

# プロット用パッケージ
import plotly.graph_objects as go
import plotly.express as px
import matplotlib.pyplot as plt
import matplotlib.dates as dates
import seaborn as sns

# COMMAND ----------

# MAGIC %md 
# MAGIC ## 日付フォーマットのための基本的なデータクレンジング
# MAGIC Delta テーブルは Delta Sharing を使用して特定のカタログ（ここでは `hive_metastore`）にマッピングされているため、シンプルな SQL を使用するだけで、さまざまな取引所にわたる異なる暗号資産ペアの情報を取得できます。

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from hive_metastore.default.ndlda_trades_prod

# COMMAND ----------

# MAGIC %md
# MAGIC 上記のデータセットには、すべての取引所および各種暗号資産ペアにわたるティックごとの取引情報が含まれています。このデータセットは、複数の取引所にわたる特定の時間帯における価格変動を OHLC チャートで理解するために有用です。データセットは Delta Lake ファイル形式で保存されており、取引所と暗号資産ペアでパーティション分割されているため、ファイルレベルでの効率的なデータスキップにより読み取りパフォーマンスが大幅に向上します。

# COMMAND ----------

# MAGIC %sql
# MAGIC show partitions hive_metastore.default.ndlda_trades_prod

# COMMAND ----------

# MAGIC %md 
# MAGIC ## 日付フォーマットのための基本的なデータクレンジング
# MAGIC Delta テーブルは Delta Sharing を使用して特定のカタログ（ここでは `hive_metastore`）にマッピングされているため、シンプルな SQL を使用するだけで、さまざまな取引所にわたる異なる暗号資産ペアの情報を取得できます。

# COMMAND ----------

from pyspark.sql.functions import *
import pyspark.sql.functions as F
import pyspark.sql.types as T

df = spark.sql("""
select 
  exchange_timestamp, 
  exchange, 
  price, 
  pair, 
  volume
from hive_metastore.default.ndlda_trades_prod 
where pair = 'btc_usd'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC 2 つのデータセットにおいて、データのセグメント化とグループ化に最も重要なカラムは「pair」「exchange」「exchange_timestamp」です。これらのカラムにより、暗号資産ペア、気配値・取引が掲載されている取引所、および TAQ データに記録された取引所のタイムスタンプを確認できます。タイムスタンプカラムは UNIX 時間の long 値であるため、人間が読み取れる形式に変換する必要があります。Spark を使用することで、カラムを変換して新しいカラムを追加し、データを見やすくするとともに、日付・時・分・秒ごとに異なるカラムに分割することが簡単に行えます。

# COMMAND ----------

def enrich_with_time(df):
  return df \
  .withColumn("datetime", from_unixtime(df.exchange_timestamp.cast("bigint") / 1000).cast("timestamp")) \
  .withColumn("unix_timestamp", unix_timestamp("datetime", "yyyy-MM-dd HH:mm:ss")) \
  .withColumn("exchange_timestamp_parsed", from_unixtime("unix_timestamp")) \
  .withColumn("date", to_date("exchange_timestamp_parsed")) \
  .withColumn("hour", hour(col("exchange_timestamp_parsed"))) \
  .withColumn("minute", minute(col("exchange_timestamp_parsed"))) \
  .withColumn("second", second(col("exchange_timestamp_parsed")))

# COMMAND ----------

df = df.transform(enrich_with_time)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC さまざまな取引所における `btc_usd` の平均価格を比較できます。

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC   distinct(`exchange`), 
# MAGIC   avg(`price`) as AveragePrice 
# MAGIC from hive_metastore.default.ndlda_trades_prod
# MAGIC where `date` = '2022-06-08' 
# MAGIC and `pair` = 'btc_usd'
# MAGIC group by `exchange`

# COMMAND ----------

# MAGIC %md 
# MAGIC ## 日次始値データのプロット
# MAGIC データを扱いやすいサイズに絞り込んだ上で、Spark を pandas DataFrame に変換することで、この情報を素早く簡単に可視化できます。
# MAGIC イントラデイの価格変動をさらに分析するために、ティックデータから OHLC データセットを構築します。100,000 行のみをサンプリングし、1 分のウィンドウ集計を適用します。

# COMMAND ----------

tick_data = df.limit(100000).toPandas()

timeframe = "1min"
tick_data["datetime"] = pd.to_datetime(tick_data["exchange_timestamp_parsed"])
tick_data.set_index("datetime", inplace=True)

# COMMAND ----------

# 5 分間隔を設定
timeframe = "5min"

ohlcv_data = pd.DataFrame(columns=["pair", "open", "high", "low", "close"])

for pair in tick_data["pair"].unique():
    ohlcv_symbol = (
        tick_data.loc[tick_data["pair"] == pair, "price"].resample(timeframe).ohlc()
    )
    ohlcv_symbol["pair"] = pair
    ohlcv_data = ohlcv_data.append(ohlcv_symbol, sort=False)

# COMMAND ----------

# MAGIC %md
# MAGIC 単純なローソク足チャートと、日中の価格変動を示す移動平均のオーバーレイを確認してみましょう。同一ノートブック上で mplfinance などの追加パッケージを使用することで、スライダーウィンドウ付きのローソク足など、より複雑な可視化を行うことができます。

# COMMAND ----------

import plotly.graph_objects as go
import pandas as pd

fig = go.Figure(
    data=go.Ohlc(
        x=ohlcv_data.index,
        open=ohlcv_data["open"],
        high=ohlcv_data["high"],
        low=ohlcv_data["low"],
        close=ohlcv_data["close"],
    )
)
fig.show()

# COMMAND ----------

import mplfinance as mpf

mpf.plot(
    ohlcv_data,
    type="candle",
    volume=False,
    mav=(3, 6, 9),  
    figratio=(3, 1),
    style="yahoo",
    title="Bitcoin-USD Candle on June 7th, 2022",
);

# COMMAND ----------

# MAGIC %md
# MAGIC 次に視点を変えて、マーケットデプスや買値・売値スプレッドなど、資産の他のメトリクスを探索してみましょう。この分析では注文板データを使用し、先ほど紹介したのと同じ日付・時刻変換を適用します。

# COMMAND ----------

from pyspark.sql.functions import *
import pyspark.sql.functions as F
import pyspark.sql.types as T
df = spark.sql("""
select 
  exchange_timestamp, 
  exchange, 
  pair, 
  bid_volume, 
  bid, 
  ask_volume, 
  ask, 
  date 
from hive_metastore.default.bbo_prod 
and pair = 'btc_usd'
""")

# COMMAND ----------

df = df.transform(enrich_with_time)
df = df.withColumn('spread', round(((df.ask - df.bid)/df.ask)*100,4))
display(df)

# COMMAND ----------

# MAGIC %md 
# MAGIC ## ある時点のスナップショットにおけるマーケットデプスの理解
# MAGIC 暗号資産の取引状況を真に理解するには、取引そのものだけでなく、取引のリクイディティとタイミングも考慮することが重要です。本ノートブックでは、最も気配値が付く時間帯を可視化し、取引の可能性が最も高い時間帯に関する洞察を得る方法を示します。特定の日時にドリルダウンすることで、価格・数量に関する詳細情報や、銘柄全体の取引状況を確認できます。Pandas などのツールを使用することで、これらの情報を素早く簡単に可視化できます。

# COMMAND ----------

sdf = df.filter((df.exchange == "binanceus") & (df.date == "2022-10-09") & (df.hour == "0") & (df.minute == "0") & (df.second == "27") )
pdf = sdf.toPandas()

# COMMAND ----------

fig, ax = plt.subplots(figsize=(20, 10))
sns.ecdfplot(
    x="bid", weights="bid_volume", stat="count", complementary=True, data=pdf, ax=ax
)
sns.ecdfplot(x="ask", weights="ask_volume", stat="count", data=pdf, ax=ax)
ax.set_xlabel("Price")
ax.set_ylabel("Quantity")

plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ビッドアスクスプレッドは特定の証券のリクイディティ指標であることはよく知られています。さまざまな取引所のビッドアスクスプレッドのパーセンテージを確認してみましょう。

# COMMAND ----------

df = spark.sql("""
select 
  exchange_timestamp, 
  exchange, 
  pair, 
  bid_volume, 
  bid, 
  ask_volume, 
  ask, 
  date 
from hive_metastore.default.bbo_prod""")

df = df.transform(enrich_with_time)
df = df.withColumn("spread", round(((df.ask - df.bid) / df.ask) * 100, 4))
display(df)
