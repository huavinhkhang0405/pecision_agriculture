import json, os
from pathlib import Path
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import joblib
import yaml

PROJECT_ROOT = Path('.')
models_dir = PROJECT_ROOT / 'models'
processed_dir = PROJECT_ROOT / 'data' / 'processed'
fixtures_dir = PROJECT_ROOT / 'tests' / 'fixtures'
fixtures_dir.mkdir(parents=True, exist_ok=True)

with open(processed_dir / 'features_metadata.json') as f:
    meta = json.load(f)

with open('configs/feature_contract.yaml') as f:
    contract = yaml.safe_load(f)

raw_cols = meta['feature_cols_raw']
scaled_cols = meta['feature_cols_scaled']
target_cols = meta['target_cols']
parity_vars = contract['sequence_specs']['parity_vars']

df_test = pd.read_parquet(processed_dir / 'test.parquet')

for sv in ['dist_tien_km', 'dist_hau_km', 'latitude', 'longitude']:
    if f'{sv}_scaled' not in df_test.columns:
        m, s = df_test[sv].mean(), df_test[sv].std()
        df_test[f'{sv}_scaled'] = (df_test[sv] - m) / s

with open(models_dir / 'linear_residual_swvl1_t3.json') as f:
    linear_art = json.load(f)
linear_weights = np.array(linear_art['weights'], dtype=np.float32)
linear_intercept = float(linear_art['intercept'])

rf_dir_model = joblib.load(models_dir / 'random_forest_baseline.joblib')
rf_res_model = joblib.load(models_dir / 'rf_residual_baseline.joblib')

class HorizonHeadsLSTM(nn.Module):
    def __init__(self, input_size: int = 14, hidden_size: int = 64, num_layers: int = 2, dropout: float = 0.1):
        super(HorizonHeadsLSTM, self).__init__()
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        self.head_t1 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))
        self.head_t2 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))
        self.head_t3 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))

    def forward(self, x):
        out, _ = self.lstm(x)
        h = out[:, -1, :]
        delta_t1 = self.head_t1(h)
        delta_t2 = self.head_t2(h)
        delta_t3 = self.head_t3(h)
        return torch.cat([delta_t1, delta_t2, delta_t3], dim=1)

lstm_model = HorizonHeadsLSTM(input_size=14, hidden_size=64, num_layers=2)
lstm_model.load_state_dict(torch.load(models_dir / 'dl4j_swvl1_t2_checkpoint.pt'))
lstm_model.eval()

df_test['date_dt'] = pd.to_datetime(df_test['date'])
valid_samples = []

for cell_id, group in df_test.groupby('cell_id'):
    group = group.sort_values('date_dt')
    indices = group.index.tolist()
    if len(indices) >= 8:
        valid_samples.extend(indices[7:])

df_valid = df_test.loc[valid_samples]

dry_idx = df_valid[(df_valid['date_dt'].dt.month == 1) & (df_valid['tp'] == 0.0)].index[0]
early_rain_idx = df_valid[(df_valid['date_dt'].dt.month == 5) & (df_valid['tp'] > 5.0)].index[0]
flood_idx = df_valid[(df_valid['date_dt'].dt.month == 9) & (df_valid['swvl1'] > 0.40)].index[0]
extreme_idx = df_valid[df_valid['tp'] >= 25.0].index[0]
river_idx = df_valid[df_valid['dist_tien_km'] == df_valid['dist_tien_km'].min()].index[0]

smoke_indices = [int(dry_idx), int(early_rain_idx), int(flood_idx), int(extreme_idx), int(river_idx)]

rng = np.random.RandomState(42)
all_remaining = list(set(df_valid.index) - set(smoke_indices))
regression_indices = [int(idx) for idx in rng.choice(all_remaining, size=100, replace=False)]

def extract_case(idx, sample_id, category):
    row = df_test.loc[idx]
    cell_id = int(row['cell_id'])
    curr_date = row['date_dt']
    
    group = df_test[df_test['cell_id'] == cell_id].sort_values('date_dt')
    sub = group[group['date_dt'] <= curr_date].tail(7)
    seq_vals = sub[parity_vars].values.tolist()
    
    raw_dict = {col: float(row[col]) for col in raw_cols}
    scaled_dict = {col: float(row[col]) for col in scaled_cols}
    targets_dict = {col: float(row[col]) for col in target_cols}
    
    X_raw = np.array([row[raw_cols].values])
    y0_vals = np.array([
        row['swvl1'], row['swvl2'], row['swvl3'],
        row['swvl1'], row['swvl2'], row['swvl3'],
        row['swvl1'], row['swvl2'], row['swvl3']
    ], dtype=np.float32)
    
    rf_dir_preds = rf_dir_model.predict(X_raw)[0]
    rf_res_delta = rf_res_model.predict(X_raw)[0]
    rf_res_preds = y0_vals + rf_res_delta
    linear_delta = np.dot(linear_weights, X_raw[0]) + linear_intercept
    linear_pred_swvl1_t3 = float(row['swvl1'] + linear_delta)
    seq_tensor = torch.tensor([seq_vals], dtype=torch.float32)
    with torch.no_grad():
        lstm_delta = lstm_model(seq_tensor).numpy()[0]
    lstm_preds = y0_vals + lstm_delta
    
    hybrid_preds = {
        'target_swvl1_t1': float(rf_res_preds[0]),
        'target_swvl2_t1': float(rf_dir_preds[1]),
        'target_swvl3_t1': float(rf_res_preds[2]),
        'target_swvl1_t2': float(lstm_preds[3]),
        'target_swvl2_t2': float(rf_dir_preds[4]),
        'target_swvl3_t2': float(rf_res_preds[5]),
        'target_swvl1_t3': linear_pred_swvl1_t3,
        'target_swvl2_t3': float(rf_dir_preds[7]),
        'target_swvl3_t3': float(rf_res_preds[8])
    }
    
    theta_root = hybrid_preds['target_swvl2_t2']
    mad = 0.28
    fc = 0.38
    dr = 0.30
    eff = 0.75
    max_app = 45.0
    stress = theta_root < mad
    if stress:
        i_rec = (1000.0 * dr * max(0.0, fc - theta_root)) / eff
        i_rec = min(i_rec, max_app) # Capped by max application depth
        awd_decision = 'TRIGGER_IRRIGATION'
    else:
        i_rec = 0.0
        awd_decision = 'MAINTAIN_AWD_DRYING'
        
    irrigation_dict = {
        'root_depth_m': dr,
        'mad_threshold': mad,
        'fc_threshold': fc,
        'theta_rootzone_predicted': round(theta_root, 4),
        'water_stress_flag': bool(stress),
        'recommended_irrigation_mm': round(float(i_rec), 2),
        'awd_decision': awd_decision
    }
    
    return {
        'sample_id': sample_id,
        'category': category,
        'cell_id': cell_id,
        'date': str(row['date']),
        'raw_features': raw_dict,
        'scaled_features': scaled_dict,
        'sequence_tensor_7x14': seq_vals,
        'expected_targets': targets_dict,
        'expected_hybrid_predictions': hybrid_preds,
        'expected_irrigation_recommendation': irrigation_dict
    }

smoke_cases = [
    extract_case(smoke_indices[0], 'smoke_01_dry_season', 'dry_season'),
    extract_case(smoke_indices[1], 'smoke_02_early_rain', 'early_rain'),
    extract_case(smoke_indices[2], 'smoke_03_peak_flood', 'peak_flood'),
    extract_case(smoke_indices[3], 'smoke_04_extreme_precipitation', 'extreme_rain'),
    extract_case(smoke_indices[4], 'smoke_05_riverine_zone', 'near_river')
]

with open(fixtures_dir / 'smoke_cases.json', 'w', encoding='utf-8') as f:
    json.dump({'fixture_version': '1.0', 'count': len(smoke_cases), 'cases': smoke_cases}, f, indent=2)

regression_cases = []
for i, idx in enumerate(regression_indices):
    regression_cases.append(extract_case(idx, f'regression_sample_{i+1:03d}', 'regression_coverage'))

with open(fixtures_dir / 'regression_cases.json', 'w', encoding='utf-8') as f:
    json.dump({'fixture_version': '1.0', 'count': len(regression_cases), 'cases': regression_cases}, f, indent=2)

import hashlib
def sha256_file(filepath):
    h = hashlib.sha256()
    with open(filepath, 'rb') as f:
        while chunk := f.read(8192):
            h.update(chunk)
    return h.hexdigest()

manifest = {
    'smoke_cases_sha256': sha256_file(fixtures_dir / 'smoke_cases.json'),
    'regression_cases_sha256': sha256_file(fixtures_dir / 'regression_cases.json'),
    'smoke_count': len(smoke_cases),
    'regression_count': len(regression_cases),
    'fixture_contract_version': '1.0'
}
with open(fixtures_dir / 'fixtures_manifest.json', 'w') as f:
    json.dump(manifest, f, indent=2)

print('✓ Re-generated fixtures with max_application_mm constraint and updated manifest')
