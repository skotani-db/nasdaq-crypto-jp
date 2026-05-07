# Databricks notebook source
# MAGIC %md
# MAGIC <img src=https://d1r5llqwmkrl74.cloudfront.net/notebooks/fsi/fs-lakehouse-logo-transparent.png width="600px">
# MAGIC 
# MAGIC [![DBR](https://img.shields.io/badge/DBR-11.3ML-red?logo=databricks&style=for-the-badge)](https://docs.databricks.com/release-notes/runtime/11.3.html)
# MAGIC [![CLOUD](https://img.shields.io/badge/CLOUD-ALL-blue?logo=googlecloud&style=for-the-badge)](https://databricks.com/try-databricks)
# MAGIC [![POC](https://img.shields.io/badge/POC-3 days-green?style=for-the-badge)](https://databricks.com/try-databricks)
# MAGIC 
# MAGIC **データ探索** *とは、基本的な問いを立てることで新しいデータセットを調査し、さらなる分析に向けた洞察を得るプロセスです。ブロックチェーンネットワーク、暗号資産市場、分散型金融といった膨大なデジタル資産データへのシームレスなアクセスを提供することは、取引・リスク戦略を支える上で不可欠です。[Nasdaq Data Link Digital Assets](https://data.nasdaq.com/publishers/NDLDA) は、Nasdaq の Investment Intelligence 製品群の一部であり、顧客が十分な情報に基づいた意思決定を行えるよう大きな価値を提供するよう設計されています。世界初の電子株式市場を創設した Nasdaq のテクノロジーは、50 か国以上の 70 以上の市場を支え、世界の証券取引の 10 件に 1 件を処理しています。[Amberdata](https://www.amberdata.io/) との共同開発により、Digital Assets Market Data は 15 の取引所にわたる 2,000 以上の暗号資産ペアの取引・板情報（気配値上位・板全体）を網羅しています。これはペタバイト規模のプロダクト群であり、多くの方にとって全体像の把握が困難な場合があります*
# MAGIC 
# MAGIC ___
# MAGIC 
# MAGIC Mitch Tessier, Josh Seidel, Sri Ghattamaneni, Vionna Lo, Joe Widen

# COMMAND ----------

# MAGIC %md
# MAGIC <img src='https://raw.githubusercontent.com/databricks-industry-solutions/nasdaq-crypto/main/images/high_level_workflow.png' width=800>

# COMMAND ----------

# MAGIC %md
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved. このノートブック内のソースコードは Databricks License [https://databricks.com/db-license-source] に従って提供されます。含まれる、または参照されているすべてのサードパーティライブラリは以下に記載のライセンスに従います。
# MAGIC 
# MAGIC | ライブラリ                             | 説明                    | ライセンス  | ソース                                              |
# MAGIC |----------------------------------------|-------------------------|------------|-----------------------------------------------------|
# MAGIC | mplfinance                             | 可視化ライブラリ         | BSD        | https://pypi.org/project/mplfinance/                |
