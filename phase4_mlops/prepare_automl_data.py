"""Phase 4.1 data preparation (Track EVEN): chronological train / validation / test files.

Writes three CSVs for Azure Machine Learning automated ML and a short diagnostics report
(class balance, a leakage check and a quick local baseline) to evidence/phase_4/.
Only the ten pre-outcome features named in the brief are kept; the target and row IDs
are excluded. 'Humidity_%' is renamed 'Humidity_pct' so the column name is safe in AutoML.
"""
import os

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.tree import DecisionTreeClassifier

SOURCE = "data/raw/warehouse_iot_dataset.csv"
OUT_DIR = "phase4_mlops/automl_data"
REPORT = "evidence/phase_4/4_1_data_prep.txt"
CATEGORICAL = ["Warehouse_ID", "Section_ID"]
NUMERIC = ["Current_Stock_Level", "Stock_Capacity", "Temperature_C", "Humidity_pct",
           "Order_Quantity", "Order_Fulfillment_Time_sec", "Transport_Delay_sec",
           "Actual_Demand"]
FEATURES = CATEGORICAL + NUMERIC
LABEL = "Target"

df = pd.read_csv(SOURCE, parse_dates=["Timestamp"]).rename(columns={"Humidity_%": "Humidity_pct"})
df = df.sort_values("Timestamp", kind="stable").reset_index(drop=True)
n = len(df)
cut1, cut2 = int(n * 0.70), int(n * 0.85)
parts = {"train": df.iloc[:cut1], "validation": df.iloc[cut1:cut2], "test": df.iloc[cut2:]}

lines = [f"Native rows used: {n} (all of them; the brief allows up to 10,000)",
         f"Missing values in features/label: {int(df[FEATURES + [LABEL]].isna().sum().sum())}",
         f"Overall positive rate (Target=1): {df[LABEL].mean():.3f} "
         f"({int(df[LABEL].sum())} of {n})",
         "Chronological split by native Timestamp (70% / 15% / 15%):"]
os.makedirs(OUT_DIR, exist_ok=True)
for name, part in parts.items():
    part[FEATURES + [LABEL]].to_csv(f"{OUT_DIR}/{name}.csv", index=False)
    lines.append(f"  {name:<10} {len(part):>5} rows  {part['Timestamp'].min()} -> "
                 f"{part['Timestamp'].max()}  positive rate {part[LABEL].mean():.3f}")

train, test = parts["train"], parts["test"]
lines.append("")
lines.append("Leakage check 1: Target rate by stock/capacity utilisation band (all rows)")
util = df["Current_Stock_Level"] / df["Stock_Capacity"].replace(0, np.nan)
bands = pd.cut(util, [0, 0.1, 0.2, 0.3, 0.4, 0.6, 0.8, 1.0], include_lowest=True)
for band, rate in df.groupby(bands, observed=True)[LABEL].mean().items():
    lines.append(f"  utilisation {band}: positive rate {rate:.3f}")

lines.append("Leakage check 2: single-feature ROC-AUC on the chronological test set")
for col in NUMERIC:
    auc = roc_auc_score(test[LABEL], test[col])
    lines.append(f"  {col:<28} {max(auc, 1 - auc):.3f}")

x_tr = pd.get_dummies(train[FEATURES], columns=CATEGORICAL)
x_te = (pd.get_dummies(test[FEATURES], columns=CATEGORICAL)
        .reindex(columns=x_tr.columns, fill_value=0))
mu, sd = x_tr.mean(), x_tr.std().replace(0, 1)
logit = LogisticRegression(max_iter=2000).fit((x_tr - mu) / sd, train[LABEL])
tree = DecisionTreeClassifier(max_depth=4, random_state=42).fit(x_tr, train[LABEL])
lines.append("Local baselines (test ROC-AUC), only to sanity-check what AutoML should reach:")
p_logit = logit.predict_proba((x_te - mu) / sd)[:, 1]
p_tree = tree.predict_proba(x_te)[:, 1]
lines.append(f"  logistic regression  {roc_auc_score(test[LABEL], p_logit):.3f}")
lines.append(f"  decision tree (d=4)  {roc_auc_score(test[LABEL], p_tree):.3f}")

os.makedirs(os.path.dirname(REPORT), exist_ok=True)
with open(REPORT, "w") as f:
    f.write("\n".join(lines))
print("\n".join(lines))