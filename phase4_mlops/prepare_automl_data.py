
"""Phase 4.1 data preparation (Track EVEN): chronological train / validation / test files.

Writes three CSVs for Azure Machine Learning automated ML and a short diagnostics report
(class balance, a leakage check and a quick local baseline) to evidence/phase_4/.
Only the ten pre-outcome features named in the brief are kept; the target and row IDs
are excluded. 'Humidity_%' is renamed 'Humidity_pct' so the column name is safe in AutoML.
"""

# Import os for creating output directories and saving diagnostic reports.
import os

# Import NumPy for numerical operations and handling invalid utilisation values.
import numpy as np

# Import Pandas for loading, sorting, splitting and preparing the dataset.
import pandas as pd

# Import Logistic Regression and Decision Tree models for local baseline evaluation.
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.tree import DecisionTreeClassifier

# Define the path to the original warehouse IoT dataset.
SOURCE = "data/raw/warehouse_iot_dataset.csv"

# Define the directory where the prepared AutoML datasets will be saved.
OUT_DIR = "phase4_mlops/automl_data"

# Define the path for the data preparation and diagnostic report.
REPORT = "evidence/phase_4/4_1_data_prep.txt"

# Identify the categorical features that require one-hot encoding.
CATEGORICAL = ["Warehouse_ID", "Section_ID"]

# Identify the numerical features used for model training.
NUMERIC = ["Current_Stock_Level", "Stock_Capacity", "Temperature_C", "Humidity_pct",
           "Order_Quantity", "Order_Fulfillment_Time_sec", "Transport_Delay_sec",
           "Actual_Demand"]

# Combine the categorical and numerical columns to define the complete input feature set.
FEATURES = CATEGORICAL + NUMERIC

# Specify the target column that the AutoML models will predict.
LABEL = "Target"

# Load the original dataset and convert Timestamp values into datetime format.
# Rename Humidity_% to Humidity_pct to provide a safer column name for AutoML.
df = pd.read_csv(SOURCE, parse_dates=["Timestamp"]).rename(columns={"Humidity_%": "Humidity_pct"})

# Sort all records chronologically using the native Timestamp column.
# Stable sorting preserves the original relative order of records with equal timestamps.
df = df.sort_values("Timestamp", kind="stable").reset_index(drop=True)

# Obtain the total number of records in the dataset.
n = len(df)

# Calculate the row positions for the 70% and 85% chronological split boundaries.
cut1, cut2 = int(n * 0.70), int(n * 0.85)

# Divide the chronologically sorted data into training, validation and testing sets.
# The first 70% is used for training, the next 15% for validation,
# and the final 15% for testing.
parts = {"train": df.iloc[:cut1], "validation": df.iloc[cut1:cut2], "test": df.iloc[cut2:]}

# Initialise the diagnostic report with dataset size, missing-value count,
# overall positive class rate and the chronological split approach.
lines = [f"Native rows used: {n} (all of them; the brief allows up to 10,000)",
         f"Missing values in features/label: {int(df[FEATURES + [LABEL]].isna().sum().sum())}",
         f"Overall positive rate (Target=1): {df[LABEL].mean():.3f} "
         f"({int(df[LABEL].sum())} of {n})",
         "Chronological split by native Timestamp (70% / 15% / 15%):"]

# Create the output directory if it does not already exist.
os.makedirs(OUT_DIR, exist_ok=True)

# Save each dataset split as a separate CSV file.
# Only the selected input features and Target label are included.
# The Timestamp and other row-identification columns are excluded.
for name, part in parts.items():
    part[FEATURES + [LABEL]].to_csv(f"{OUT_DIR}/{name}.csv", index=False)

    # Record the number of rows, timestamp range and positive class rate for each split.
    lines.append(f"  {name:<10} {len(part):>5} rows  {part['Timestamp'].min()} -> "
                 f"{part['Timestamp'].max()}  positive rate {part[LABEL].mean():.3f}")

# Keep the training and testing portions available for the diagnostic checks and baselines.
train, test = parts["train"], parts["test"]

# Add a section to the report examining the relationship between
# stock utilisation and the positive Target rate.
lines.append("")
lines.append("Leakage check 1: Target rate by stock/capacity utilisation band (all rows)")

# Calculate stock utilisation as current stock divided by stock capacity.
# Replace zero capacity values with NaN to avoid division by zero.
util = df["Current_Stock_Level"] / df["Stock_Capacity"].replace(0, np.nan)

# Group utilisation values into predefined percentage bands.
# include_lowest=True includes the lowest boundary in the first band.
bands = pd.cut(util, [0, 0.1, 0.2, 0.3, 0.4, 0.6, 0.8, 1.0], include_lowest=True)

# Calculate and record the average Target value within each utilisation band.
# The mean represents the positive class rate for that band.
for band, rate in df.groupby(bands, observed=True)[LABEL].mean().items():
    lines.append(f"  utilisation {band}: positive rate {rate:.3f}")

# Add a second diagnostic section to examine the predictive strength
# of each numerical feature individually on the chronological test set.
lines.append("Leakage check 2: single-feature ROC-AUC on the chronological test set")

# Calculate the ROC-AUC for each numerical feature individually.
for col in NUMERIC:
    auc = roc_auc_score(test[LABEL], test[col])

    # Use the larger of AUC and 1-AUC so that a feature with an inverse
    # relationship to the positive class is also represented by its
    # stronger directional discrimination score.
    lines.append(f"  {col:<28} {max(auc, 1 - auc):.3f}")

# Convert categorical training features into dummy/indicator columns.
x_tr = pd.get_dummies(train[FEATURES], columns=CATEGORICAL)

# Apply the same categorical encoding to the test data.
# Reindex the test columns to match the training feature structure,
# filling any missing dummy columns with zeros.
x_te = (pd.get_dummies(test[FEATURES], columns=CATEGORICAL)
        .reindex(columns=x_tr.columns, fill_value=0))

# Calculate the training feature means and standard deviations.
# Replace zero standard deviations with 1 to avoid division by zero.
mu, sd = x_tr.mean(), x_tr.std().replace(0, 1)

# Train a Logistic Regression baseline using standardised training features.
logit = LogisticRegression(max_iter=2000).fit((x_tr - mu) / sd, train[LABEL])

# Train a Decision Tree baseline with a maximum depth of four.
# A fixed random state makes the model results reproducible.
tree = DecisionTreeClassifier(max_depth=4, random_state=42).fit(x_tr, train[LABEL])

# Add a report heading explaining that these local models are used
# as reference baselines for checking the expected AutoML performance.
lines.append("Local baselines (test ROC-AUC), only to sanity-check what AutoML should reach:")

# Generate positive-class probabilities from the Logistic Regression model.
# Apply the same training-based standardisation to the test features.
p_logit = logit.predict_proba((x_te - mu) / sd)[:, 1]

# Generate positive-class probabilities from the Decision Tree model.
p_tree = tree.predict_proba(x_te)[:, 1]

# Calculate and record the test ROC-AUC for the Logistic Regression baseline.
lines.append(f"  logistic regression  {roc_auc_score(test[LABEL], p_logit):.3f}")

# Calculate and record the test ROC-AUC for the Decision Tree baseline.
lines.append(f"  decision tree (d=4)  {roc_auc_score(test[LABEL], p_tree):.3f}")

# Create the evidence directory if it does not already exist.
os.makedirs(os.path.dirname(REPORT), exist_ok=True)

# Write the complete diagnostic report to the specified text file.
with open(REPORT, "w") as f:
    f.write("\n".join(lines))

# Print the diagnostic report in the terminal for immediate review.
print("\n".join(lines))
