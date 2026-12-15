"""
Mekong Precision Agriculture - FAO-56 Soil Water Balance Engine
Simulates realistic soil moisture dynamics (SWVL1, SWVL2, SWVL3)
for Mekong Delta rice paddies (An Giang and Dong Thap) based on:
1. Ambient meteorology (Open-Meteo live API or ESP32 simulated sensors)
2. FAO-56 Crop Evapotranspiration (ETc = Kc * Ks * ET0)
3. Soil physical properties (Alluvial and acid-sulfate soils)
4. Hydrological inflows: Effective rainfall (Peff) and Irrigation events (I)
"""

import math
from typing import Dict, Any


class SoilParameters:
    """Soil physical constants for Mekong alluvial soils."""
    def __init__(self, soil_type: str = "Phù sa ngọt ven sông"):
        self.soil_type = soil_type
        if "phèn" in soil_type.lower():
            # Heavy clay / acid-sulfate soil
            self.theta_sat = 0.52   # Saturation (m3/m3)
            self.theta_fc = 0.42    # Field capacity (m3/m3)
            self.theta_wp = 0.22    # Wilting point (m3/m3)
            self.ksat_mm_day = 8.0  # Infiltration rate
        else:
            # Alluvial silt loam / silty clay loam
            self.theta_sat = 0.48   # Saturation (m3/m3)
            self.theta_fc = 0.38    # Field capacity (m3/m3)
            self.theta_wp = 0.18    # Wilting point (m3/m3)
            self.ksat_mm_day = 15.0 # Infiltration rate
            
        self.taw = self.theta_fc - self.theta_wp
        self.p_depletion = 0.25 # Rice AWD drying tolerance


class FAO56WaterBalanceModel:
    """
    FAO-56 compliant soil moisture balance tracker.
    Maintains volumetric soil moisture for:
    - Layer 1 (0 - 7 cm): Topsoil / surface evaporation zone
    - Layer 2 (7 - 28 cm): Active root zone
    - Layer 3 (28 - 100 cm): Deep percolation & capillary reserve
    """
    def __init__(
        self,
        cell_id: str,
        soil_type: str = "Phù sa ngọt ven sông",
        init_swvl1: float = 0.35,
        init_swvl2: float = 0.38,
        init_swvl3: float = 0.40,
        kc: float = 1.15
    ):
        self.cell_id = cell_id
        self.soil = SoilParameters(soil_type)
        self.kc = kc
        self.swvl1 = float(init_swvl1)
        self.swvl2 = float(init_swvl2)
        self.swvl3 = float(init_swvl3)
        self.cumulative_rain_mm = 0.0
        self.cumulative_irrigation_mm = 0.0
        self.cumulative_et0_mm = 0.0

    @property
    def rootzone_moisture(self) -> float:
        return 0.25 * self.swvl1 + 0.55 * self.swvl2 + 0.20 * self.swvl3

    @property
    def water_stress_coefficient(self) -> float:
        theta_crit = self.soil.theta_wp + (1.0 - self.soil.p_depletion) * self.soil.taw
        if self.swvl2 >= theta_crit:
            return 1.0
        elif self.swvl2 <= self.soil.theta_wp:
            return 0.0
        else:
            return max(0.0, min(1.0, (self.swvl2 - self.soil.theta_wp) / (theta_crit - self.soil.theta_wp)))

    def calculate_et0(
        self,
        temp_c: float,
        humidity_pct: float,
        solar_mj_m2: float,
        wind_speed_kmh: float = 7.0
    ) -> float:
        lambda_val = 2.45
        t = max(10.0, min(45.0, temp_c))
        es = 0.6108 * math.exp((17.27 * t) / (t + 237.3))
        delta = (4098 * es) / ((t + 237.3) ** 2)
        gamma = 0.066
        rad_mm = max(0.0, solar_mj_m2) / lambda_val
        rh_factor = max(0.4, min(1.2, 1.0 - (humidity_pct - 70.0) / 100.0))
        wind_ms = wind_speed_kmh / 3.6
        et0 = (delta / (delta + gamma)) * rad_mm * rh_factor * 0.75 + (gamma / (delta + gamma)) * 0.26 * (1.0 + 0.54 * wind_ms) * max(0.0, es * (1.0 - humidity_pct / 100.0))
        return max(0.2, min(8.5, et0))

    def step(
        self,
        dt_hours: float,
        temp_c: float,
        humidity_pct: float,
        solar_mj_m2: float,
        rain_mm: float = 0.0,
        irrigation_mm: float = 0.0,
        wind_speed_kmh: float = 7.0
    ) -> Dict[str, Any]:
        day_fraction = dt_hours / 24.0
        daily_et0 = self.calculate_et0(temp_c, humidity_pct, solar_mj_m2, wind_speed_kmh)
        step_et0 = daily_et0 * day_fraction
        ks = self.water_stress_coefficient
        step_etc = self.kc * ks * step_et0

        peff = max(0.0, rain_mm - 0.5) if rain_mm > 0.5 else 0.0
        irrigation_inflow = max(0.0, irrigation_mm)
        total_inflow = peff + irrigation_inflow

        d1 = 70.0
        d2 = 210.0
        d3 = 720.0

        w1 = self.swvl1 * d1 + total_inflow
        w2 = self.swvl2 * d2
        w3 = self.swvl3 * d3

        et_l1 = step_etc * 0.45
        et_l2 = step_etc * 0.45
        et_l3 = step_etc * 0.10

        w1 -= min(max(0.0, w1 - self.soil.theta_wp * d1), et_l1)
        w2 -= min(max(0.0, w2 - self.soil.theta_wp * d2), et_l2)
        w3 -= min(max(0.0, w3 - self.soil.theta_wp * d3), et_l3)

        w1_fc = self.soil.theta_fc * d1
        w1_sat = self.soil.theta_sat * d1
        surface_runoff = max(0.0, w1 - w1_sat)
        w1 = min(w1, w1_sat)

        percolation_1_to_2 = max(0.0, (w1 - w1_fc) * 0.5)
        w1 -= percolation_1_to_2
        w2 += percolation_1_to_2

        w2_fc = self.soil.theta_fc * d2
        w2_sat = self.soil.theta_sat * d2
        percolation_2_to_3 = max(0.0, (w2 - w2_fc) * 0.4)
        w2 -= percolation_2_to_3
        w3 += percolation_2_to_3

        w3_fc = self.soil.theta_fc * d3
        deep_drainage = max(0.0, (w3 - w3_fc) * 0.2)
        w3 -= deep_drainage

        self.swvl1 = max(self.soil.theta_wp, min(self.soil.theta_sat, w1 / d1))
        self.swvl2 = max(self.soil.theta_wp, min(self.soil.theta_sat, w2 / d2))
        self.swvl3 = max(self.soil.theta_wp, min(self.soil.theta_sat, w3 / d3))

        self.cumulative_rain_mm += rain_mm
        self.cumulative_irrigation_mm += irrigation_mm
        self.cumulative_et0_mm += step_et0

        rootzone = self.rootzone_moisture
        if rootzone < 0.24:
            status = 'CRITICAL_DRY'
            awd_action = 'IRRIGATE_IMMEDIATELY'
            recommended_mm = round((self.soil.theta_fc - rootzone) * 280.0, 1)
        elif rootzone < 0.30:
            status = 'WATCH_AWD_SAFE_DRYING'
            awd_action = 'ALLOW_SAFE_DRYING'
            recommended_mm = 0.0
        else:
            status = 'OPTIMAL_FLOODED_OR_MOIST'
            awd_action = 'NO_ACTION_REQUIRED'
            recommended_mm = 0.0

        return {
            'cell_id': self.cell_id,
            'swvl1': round(self.swvl1, 4),
            'swvl2': round(self.swvl2, 4),
            'swvl3': round(self.swvl3, 4),
            'rootzone_moisture': round(rootzone, 4),
            'et0_mm': round(step_et0, 3),
            'etc_mm': round(step_etc, 3),
            'ks': round(ks, 3),
            'runoff_mm': round(surface_runoff, 2),
            'percolation_mm': round(percolation_1_to_2 + percolation_2_to_3, 2),
            'status': status,
            'awd_action': awd_action,
            'recommended_mm': recommended_mm,
            'data_provenance': 'SIMULATED_PHYSICAL_FAO56'
        }
