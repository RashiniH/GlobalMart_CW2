"""Phase 4.1 leakage analysis: how much of the score comes from the label's own definition?

Reads the chronological CSVs written by prepare_automl_data.py and compares local models
trained with and without the two columns that define the label. The check in the first
lines shows that Target = 1 exactly when Current_Stock_Level < Actual_Demand.
"""
import os

import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score, roc_auc_score

DATA = "phase4_mlops/automl_data"
REPORT = "evidence/phase_4/4_1_leakage_ablation.txt"
LABEL = "Target"
CATEGORICAL = ["Warehouse_ID", "Section_ID"]
DEFINING = ["Current_Stock_Level", "Actual_Demand"]

train = pd.read_csv(f"{DATA}/train.csv")
test = pd.read_csv(f"{DATA}/test.csv")
ALL = [c for c in train.columns if c != LABEL]

lines = []
for name, frame in (("train", train), ("test", test)):
    rule = (frame["Current_Stock_Level"] < frame["Actual_Demand"]).astype(int)
    lines.append(f"Rule 'Target = 1 when Current_Stock_Level < Actual_Demand' "
                 f"agrees with the label on {(rule == frame[LABEL]).mean():.1%} of {name} rows")

SETS = {
    "all 10 features (as in the brief)": ALL,
    "without Actual_Demand": [c for c in ALL if c != "Actual_Demand"],
    "without Current_Stock_Level": [c for c in ALL if c != "Current_Stock_Level"],
    "without both defining columns": [c for c in ALL if c not in DEFINING],
}


def encode(frame, cols, like=None):
    x = pd.get_dummies(frame[cols], columns=[c for c in CATEGORICAL if c in cols])
    return x if like is None else x.reindex(columns=like.columns, fill_value=0)


lines.append("")
lines.append(f"{'feature set':<36}{'model':<22}{'test AUC':>9}{'test F1':>9}")
for label, cols in SETS.items():
    x_tr = encode(train, cols)
    x_te = encode(test, cols, like=x_tr)
    mu, sd = x_tr.mean(), x_tr.std().replace(0, 1)
    models = {
        "logistic regression": (LogisticRegression(max_iter=2000), (x_tr - mu) / sd,
                                (x_te - mu) / sd),
        "gradient boosting": (HistGradientBoostingClassifier(random_state=42), x_tr, x_te),
    }
    for model_name, (model, a, b) in models.items():
        model.fit(a, train[LABEL])
        prob = model.predict_proba(b)[:, 1]
        f1 = f1_score(test[LABEL], (prob >= 0.5).astype(int))
        lines.append(f"{label:<36}{model_name:<22}"
                     f"{roc_auc_score(test[LABEL], prob):>9.3f}{f1:>9.3f}")

os.makedirs(os.path.dirname(REPORT), exist_ok=True)
with open(REPORT, "w") as f:
    f.write("\n".join(lines))
print("\n".join(lines))