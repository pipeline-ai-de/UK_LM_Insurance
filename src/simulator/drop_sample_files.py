# Databricks notebook source

# COMMAND ----------

# Upstream system simulator — writes one Parquet file per entity into the landing volume.
# Each file landing there fires the ingest job's file arrival trigger.
#
# Files are written in one go with pandas/pyarrow straight to the volume path, so no
# temporary folders or part files ever appear in the watched location.

import os
import sys
from datetime import datetime, timezone

import pandas as pd

sys.path.append(os.path.abspath("../"))
from insure_lib.generator import build_batch

raw_catalog = dbutils.widgets.get("raw_catalog")
batch_size  = int(dbutils.widgets.get("batch_size"))
scenario    = dbutils.widgets.get("scenario")

landing = f"/Volumes/{raw_catalog}/landing/files"
stamp   = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

# COMMAND ----------

batch = build_batch(scenario, batch_size)

for entity, rows in batch.items():
    if not rows:
        continue
    path = f"{landing}/{entity}/{entity}_{scenario}_{stamp}.parquet"
    pd.DataFrame(rows).to_parquet(path, engine="pyarrow", index=False)
    print(f"{entity:<10} {len(rows):>5} rows → {path}")
