"""
FAO-56 Penman-Monteith Reference Evapotranspiration (ET0) for V4.0 Batch ML.

Kế thừa trực tiếp công thức vật lý từ `src/features/build_features.py` (V1-V3)
cho vùng An Giang - Đồng Tháp (ĐBSCL).
"""

import numpy as np
import pandas as pd


def calculate_fao56_et0(
    df: pd.DataFrame,
    default_u2: float = 1.8,
    albedo: float = 0.23,
) -> pd.Series:
    """
    Tính bốc thoát hơi nước tham chiếu ET0 (mm/ngày) theo chuẩn FAO-56 Penman-Monteith.

    Input columns in `df`:
      - t2m: nhiệt độ không khí 2m (°C)
      - d2m: nhiệt độ điểm sương 2m (°C)
      - ssrd: bức xạ mặt trời tích lũy ngày (MJ/m2/ngày)
      - default_u2: tốc độ gió chuẩn ở 2m (m/s)
      - albedo: hệ số phản xạ bề mặt (mặc định 0.23)
    """
    required = {"t2m", "d2m", "ssrd"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns for FAO-56 ET0: {sorted(missing)}")

    t = df["t2m"].to_numpy(dtype=np.float64, copy=False)
    t_dew = df["d2m"].to_numpy(dtype=np.float64, copy=False)
    ssrd = df["ssrd"].to_numpy(dtype=np.float64, copy=False)

    # Áp suất hơi bão hòa (es) và thực tế (ea) tính theo Tetens formula (kPa)
    es = 0.6108 * np.exp((17.27 * t) / (t + 237.3))
    ea = 0.6108 * np.exp((17.27 * t_dew) / (t_dew + 237.3))

    # Độ dốc đường cong áp suất hơi bão hòa delta (kPa/°C)
    delta = (4098.0 * es) / ((t + 237.3) ** 2)

    # Hằng số tâm lý ẩm gamma tại mực nước biển ĐBSCL (kPa/°C)
    gamma = 0.067

    # Bức xạ ròng sóng ngắn Rns (MJ/m2/ngày) & bức xạ ròng ước lượng Rn
    r_ns = (1.0 - albedo) * ssrd
    r_n = np.maximum(0.0, r_ns * 0.70)

    # Phương trình FAO-56 Penman-Monteith
    numerator = 0.408 * delta * r_n + gamma * (900.0 / (t + 273.15)) * default_u2 * (es - ea)
    denominator = delta + gamma * (1.0 + 0.34 * default_u2)
    et0 = numerator / denominator

    return pd.Series(np.maximum(0.0, et0), index=df.index, name="et0")
