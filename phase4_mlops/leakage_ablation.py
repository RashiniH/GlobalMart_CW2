
"""Phase 4.1 leakage analysis: how much of the score comes from the label's own definition?

Reads the chronological CSVs written by prepare_automl_data.py and compares local models
trained with and without the two columns that define the label. The check in the first
lines shows that Target = 1 exactly when Current_Stock_Level < Actual_Demand.
"""

# Import modules for file and directory operations.
import os

# Import Pandas for loading and preparing the datasets.
import pandas as pd

# Import the classification models used for the leakage comparison.
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression

# Import evaluation metrics to measure model performance.
from sklearn.metrics import f1_score, roc_auc_score

# Define the folder containing the chronological training and testing datasets.
DATA = "phase4_mlops/automl_data"

# Define the output text file for saving the leakage analysis results.
REPORT = "evidence/phase_4/4_1_leakage_ablation.txt"

# Specify the target column that the models will predict.
LABEL = "Target"

# Identify categorical features that need to be converted into numerical columns.
CATEGORICAL = ["Warehouse_ID", "Section_ID"]

# Identify the two features used in the rule that defines the Target label.
DEFINING = ["Current_Stock_Level", "Actual_Demand"]

# Load the prepared chronological training and testing datasets.
train = pd.read_csv(f"{DATA}/train.csv")
test = pd.read_csv(f"{DATA}/test.csv")

# Collect all input feature columns, excluding the target label.
ALL = [c for c in train.columns if c != LABEL]

# Create a list to store the findings and model evaluation results.
lines = []

# Check whether the stated label rule agrees with the actual Target values
# in both the training and testing datasets.
for name, frame in (("train", train), ("test", test)):
    # Apply the rule: Target should be 1 when current stock is below actual demand.
    rule = (frame["Current_Stock_Level"] < frame["Actual_Demand"]).astype(int)

    # Record the percentage of rows where the rule matches the existing Target label.
    lines.append(f"Rule 'Target = 1 when Current_Stock_Level < Actual_Demand' "
                 f"agrees with the label on {(rule == frame[LABEL]).mean():.1%} of {name} rows")

# Define feature combinations to compare the effect of removing label-defining columns.
# The first set uses all features, while the remaining sets remove one or both
# of the columns involved in the Target definition.
SETS = {
    "all 10 features (as in the brief)": ALL,
    "without Actual_Demand": [c for c in ALL if c != "Actual_Demand"],
    "without Current_Stock_Level": [c for c in ALL if c != "Current_Stock_Level"],
    "without both defining columns": [c for c in ALL if c not in DEFINING],
}


# Convert categorical variables into dummy/indicator columns.
# When a reference dataset is provided, align the output columns with it
# so the test data has the same feature structure as the training data.
def encode(frame, cols, like=None):
    x = pd.get_dummies(frame[cols], columns=[c for c in CATEGORICAL if c in cols])
    return x if like is None else x.reindex(columns=like.columns, fill_value=0)


# Add a heading to the report for the feature set, model and test performance metrics.
lines.append("")
lines.append(f"{'feature set':<36}{'model':<22}{'test AUC':>9}{'test F1':>9}")

# Train and evaluate models using each of the defined feature combinations.
for label, cols in SETS.items():
    # Prepare the training features using the current feature combination.
    x_tr = encode(train, cols)

    # Prepare the testing features and align their columns with the training features.
    x_te = encode(test, cols, like=x_tr)

    # Calculate training feature means and standard deviations for standardisation.
    # Replace zero standard deviations with 1 to avoid division by zero.
    mu, sd = x_tr.mean(), x_tr.std().replace(0, 1)

    # Define the two classification models and their respective input transformations.
    # Logistic Regression uses standardised features, while Gradient Boosting
    # uses the original encoded feature values.
    models = {
        "logistic regression": (LogisticRegression(max_iter=2000), (x_tr - mu) / sd,
                                (x_te - mu) / sd),
        "gradient boosting": (HistGradientBoostingClassifier(random_state=42), x_tr, x_te),
    }

    # Fit each model on the training data and evaluate it using the test data.
    for model_name, (model, a, b) in models.items():
        # Train the classifier using the selected feature set.
        model.fit(a, train[LABEL])

        # Generate predicted probabilities for the positive Target class.
        prob = model.predict_proba(b)[:, 1]

        # Convert probabilities into binary predictions using a 0.5 threshold,
        # then calculate the F1 score against the actual test labels.
        f1 = f1_score(test[LABEL], (prob >= 0.5).astype(int))

        # Record the model's test ROC-AUC and F1 scores in the results.
        lines.append(f"{label:<36}{model_name:<22}"
                     f"{roc_auc_score(test[LABEL], prob):>9.3f}{f1:>9.3f}")

# Create the evidence directory if it does not already exist.
os.makedirs(os.path.dirname(REPORT), exist_ok=True)

# Save all leakage checks and model evaluation results in the report file.
with open(REPORT, "w") as f:
    f.write("\n".join(lines))

# Print the results in the terminal for immediate inspection.
print("\n".join(lines))
