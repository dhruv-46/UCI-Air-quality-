"""
train_model.py
--------------
Offline training script.  Run this ONCE before starting the pipeline.

    python train_model.py

Trains a RandomForestRegressor on data/air_quality.csv, prints accuracy
metrics, and saves the model bundle to model/co_predictor.joblib.
"""

import os
import pandas as pd
import numpy as np
from sklearn.ensemble import RandomForestRegressor
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_absolute_error, r2_score, mean_squared_error
from sklearn.preprocessing import StandardScaler
import joblib

# ── Paths ─────────────────────────────────────────────────────────────────────
BASE      = os.path.dirname(__file__)
DATA_PATH = os.path.join(BASE, "data", "air_quality.csv")
MODEL_DIR = os.path.join(BASE, "model")
MODEL_PATH = os.path.join(MODEL_DIR, "co_predictor.joblib")

os.makedirs(MODEL_DIR, exist_ok=True)

# ── Load dataset ──────────────────────────────────────────────────────────────
print(f"Loading dataset from {DATA_PATH} …")
df = pd.read_csv(DATA_PATH)
print(f"  Rows: {len(df)}, Columns: {list(df.columns)}")

# ── Feature / target split ────────────────────────────────────────────────────
FEATURES = ["Hour", "Temperature", "RelativeHumidity",
            "NMHC_GT", "NOx_GT", "NO2_GT", "Benzene_GT"]
TARGET   = "CO_GT"

X = df[FEATURES]
y = df[TARGET]

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42
)

# ── Scaling ───────────────────────────────────────────────────────────────────
scaler = StandardScaler()
X_train_sc = scaler.fit_transform(X_train)
X_test_sc  = scaler.transform(X_test)

# ── Model ─────────────────────────────────────────────────────────────────────
print("Training RandomForestRegressor (100 trees) …")
model = RandomForestRegressor(n_estimators=100, random_state=42, n_jobs=-1)
model.fit(X_train_sc, y_train)

# ── Metrics ───────────────────────────────────────────────────────────────────
preds   = model.predict(X_test_sc)
mae     = mean_absolute_error(y_test, preds)
rmse    = mean_squared_error(y_test, preds) ** 0.5
r2      = r2_score(y_test, preds)
within_05 = (np.abs(y_test.values - preds) <= 0.5).mean()

print("\n── Model Performance ──────────────────────────────────")
print(f"  MAE                : {mae:.4f} mg/m³")
print(f"  RMSE               : {rmse:.4f} mg/m³")
print(f"  R²                 : {r2:.4f}")
print(f"  Accuracy (±0.5)    : {within_05*100:.1f}%")
print("────────────────────────────────────────────────────────\n")

# ── Feature importances ───────────────────────────────────────────────────────
imp = pd.Series(model.feature_importances_, index=FEATURES).sort_values(ascending=False)
print("Feature importances:")
for feat, score in imp.items():
    bar = "█" * int(score * 40)
    print(f"  {feat:<20} {score:.4f}  {bar}")

# ── Save ──────────────────────────────────────────────────────────────────────
bundle = {"model": model, "scaler": scaler, "features": FEATURES,
          "metrics": {"MAE": mae, "RMSE": rmse, "R2": r2, "Acc_0.5": within_05}}
joblib.dump(bundle, MODEL_PATH)
print(f"\nModel saved → {MODEL_PATH}")
