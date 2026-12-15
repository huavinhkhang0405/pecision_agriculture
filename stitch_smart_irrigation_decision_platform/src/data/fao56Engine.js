/**
 * Mekong Delta Precision Hydro - FAO-56 Soil Water Balance Engine (Node.js)
 * Grounded physical simulation for Rice paddies (An Giang & Dong Thap).
 * Governs SWVL1 (0-7cm), SWVL2 (7-28cm), and SWVL3 (28-100cm).
 */

class SoilParameters {
  constructor(soilType = 'Phù sa ngọt ven sông') {
    this.soilType = soilType;
    if (soilType.toLowerCase().includes('phèn')) {
      // Acid-sulfate heavy clay
      this.thetaSat = 0.52; // Saturation
      this.thetaFc = 0.42;  // Field Capacity
      this.thetaWp = 0.22;  // Wilting Point
    } else {
      // Alluvial silt loam / silty clay loam
      this.thetaSat = 0.48;
      this.thetaFc = 0.38;
      this.thetaWp = 0.18;
    }
    this.taw = this.thetaFc - this.thetaWp; // Total Available Water
    this.pDepletion = 0.25; // Rice AWD allowable depletion
  }
}

class FAO56Model {
  constructor(cellId, soilType = 'Phù sa ngọt ven sông', initSwvl1 = 0.35, initSwvl2 = 0.38, initSwvl3 = 0.40, kc = 1.15) {
    this.cellId = cellId;
    this.soil = new SoilParameters(soilType);
    this.kc = kc;
    this.swvl1 = Number(initSwvl1);
    this.swvl2 = Number(initSwvl2);
    this.swvl3 = Number(initSwvl3);
  }

  getRootzoneMoisture() {
    return 0.25 * this.swvl1 + 0.55 * this.swvl2 + 0.20 * this.swvl3;
  }

  getWaterStressCoefficient() {
    const thetaCrit = this.soil.thetaWp + (1.0 - this.soil.pDepletion) * this.soil.taw;
    if (this.swvl2 >= thetaCrit) return 1.0;
    if (this.swvl2 <= this.soil.thetaWp) return 0.0;
    return Math.max(0.0, Math.min(1.0, (this.swvl2 - this.soil.thetaWp) / (thetaCrit - this.soil.thetaWp)));
  }

  calculateET0(tempC, humidityPct, solarMjM2, windKmh = 7.0) {
    const lambda = 2.45;
    const t = Math.max(10.0, Math.min(45.0, tempC));
    const es = 0.6108 * Math.exp((17.27 * t) / (t + 237.3));
    const delta = (4098 * es) / Math.pow(t + 237.3, 2);
    const gamma = 0.066;
    const radMm = Math.max(0.0, solarMjM2) / lambda;
    const rhFactor = Math.max(0.4, Math.min(1.2, 1.0 - (humidityPct - 70.0) / 100.0));
    const windMs = windKmh / 3.6;

    const et0 = (delta / (delta + gamma)) * radMm * rhFactor * 0.75 +
                (gamma / (delta + gamma)) * 0.26 * (1.0 + 0.54 * windMs) * Math.max(0.0, es * (1.0 - humidityPct / 100.0));
    return Math.max(0.2, Math.min(8.5, et0));
  }

  step(dtHours, tempC, humidityPct, solarMjM2, rainMm = 0.0, irrigationMm = 0.0, windKmh = 7.0) {
    const dayFraction = dtHours / 24.0;
    const dailyEt0 = this.calculateET0(tempC, humidityPct, solarMjM2, windKmh);
    const stepEt0 = dailyEt0 * dayFraction;
    const ks = this.getWaterStressCoefficient();
    const stepEtc = this.kc * ks * stepEt0;

    const peff = rainMm > 0.5 ? Math.max(0.0, rainMm - 0.5) : 0.0;
    const totalInflow = peff + Math.max(0.0, irrigationMm);

    const d1 = 70.0;
    const d2 = 210.0;
    const d3 = 720.0;

    let w1 = this.swvl1 * d1 + totalInflow;
    let w2 = this.swvl2 * d2;
    let w3 = this.swvl3 * d3;

    const etL1 = stepEtc * 0.45;
    const etL2 = stepEtc * 0.45;
    const etL3 = stepEtc * 0.10;

    w1 -= Math.min(Math.max(0.0, w1 - this.soil.thetaWp * d1), etL1);
    w2 -= Math.min(Math.max(0.0, w2 - this.soil.thetaWp * d2), etL2);
    w3 -= Math.min(Math.max(0.0, w3 - this.soil.thetaWp * d3), etL3);

    // Cascading drainage
    const w1Fc = this.soil.thetaFc * d1;
    const w1Sat = this.soil.thetaSat * d1;
    const surfaceRunoff = Math.max(0.0, w1 - w1Sat);
    w1 = Math.min(w1, w1Sat);

    const perc1to2 = Math.max(0.0, (w1 - w1Fc) * 0.5);
    w1 -= perc1to2;
    w2 += perc1to2;

    const w2Fc = this.soil.thetaFc * d2;
    const perc2to3 = Math.max(0.0, (w2 - w2Fc) * 0.4);
    w2 -= perc2to3;
    w3 += perc2to3;

    const w3Fc = this.soil.thetaFc * d3;
    const deepDrainage = Math.max(0.0, (w3 - w3Fc) * 0.2);
    w3 -= deepDrainage;

    this.swvl1 = Math.max(this.soil.thetaWp, Math.min(this.soil.thetaSat, w1 / d1));
    this.swvl2 = Math.max(this.soil.thetaWp, Math.min(this.soil.thetaSat, w2 / d2));
    this.swvl3 = Math.max(this.soil.thetaWp, Math.min(this.soil.thetaSat, w3 / d3));

    const rootzone = this.getRootzoneMoisture();
    let status = 'OPTIMAL';
    let action = 'ĐỦ ẨM - DUY TRÌ THEO DÕI';
    let recommendedMm = 0.0;
    let stressFlag = false;

    if (rootzone < 0.24) {
      status = 'CRITICAL';
      action = 'CẦN TƯỚI NGAY - VÙNG RỄ THIẾU ẨM (AWD)';
      recommendedMm = Number(((this.soil.thetaFc - rootzone) * 280.0).toFixed(1));
      stressFlag = true;
    } else if (rootzone < 0.30) {
      status = 'WATCH';
      action = 'CẦN THEO DÕI - TIỆM CẬN NGƯỠNG HÉO (AWD SAFE DRYING)';
      recommendedMm = 12.0;
      stressFlag = false;
    }

    return {
      cellId: this.cellId,
      swvl1: Number(this.swvl1.toFixed(4)),
      swvl2: Number(this.swvl2.toFixed(4)),
      swvl3: Number(this.swvl3.toFixed(4)),
      rootzoneMoisture: Number(rootzone.toFixed(4)),
      et0Mm: Number(stepEt0.toFixed(3)),
      etcMm: Number(stepEtc.toFixed(3)),
      ks: Number(ks.toFixed(3)),
      surfaceRunoffMm: Number(surfaceRunoff.toFixed(2)),
      deepDrainageMm: Number(deepDrainage.toFixed(2)),
      status,
      action,
      recommendedMm,
      stressFlag,
      provenance: 'SIMULATED_PHYSICAL_FAO56'
    };
  }
}

module.exports = {
  SoilParameters,
  FAO56Model
};
