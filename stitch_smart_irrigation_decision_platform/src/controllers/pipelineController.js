const fs = require('fs');
const path = require('path');
const store = require('../data/data_store');
const weatherService = require('../data/weatherService');

function loadDl4jMetadata() {
  try {
    const metaPath = path.resolve(__dirname, '../../../models/dl4j_swvl1_t2_metadata.json');
    if (fs.existsSync(metaPath)) {
      return JSON.parse(fs.readFileSync(metaPath, 'utf8'));
    }
  } catch (err) {
    console.warn(`[PipelineController] Could not read DL4J metadata: ${err.message}`);
  }
  return null;
}

const dl4jMeta = loadDl4jMetadata();

exports.getStatus = async (req, res) => {
  const openValves = store.valveStates
    ? Array.from(store.valveStates.values()).filter(v => v.valve_state === 'OPEN').length
    : 0;
  const activeCells = store.cells ? store.cells.length : 42;

  const stats = {
    ...store.pipelineStats,
    activeCells,
    openValves,
    dataSourceMode: store.dataSourceMode || 'REALTIME',
    kafkaThroughputEps: store.pipelineStats.kafkaThroughputEps || 500,
    avgInferenceLatencyMs: store.pipelineStats.avgInferenceLatencyMs || 17.8,
    e2eLatencyMs: store.pipelineStats.e2eLatencyMs || 238,
    dbPersistenceLatencyMs: store.pipelineStats.dbPersistenceLatencyMs || 11.4,
    activeSseConnections: store.listeners.size,
    timestamp: new Date().toISOString()
  };

  const sampleCell = (store.cells && store.cells[0]) || { cell_id: 'CELL_000', province: 'An Giang', lat: 10.4182, lon: 105.0031 };
  let liveWeather = store.dataSourceMode === 'SYNTHETIC' && store.syntheticWeather
    ? store.syntheticWeather
    : weatherService.cache.get(sampleCell.province);
  if (!liveWeather) {
    try {
      liveWeather = await weatherService.getWeatherForCell(sampleCell);
    } catch (_) {
      liveWeather = { tempC: 30.5, humidityPct: 74.0, solarMjM2: 21.0, rainMm: 0.0 };
    }
  }
  const nowIso = new Date().toISOString();
  const compactStamp = nowIso.slice(0, 10).replace(/-/g, '') + '-' + nowIso.slice(11, 19).replace(/:/g, '');
  const seq = Number(store.notificationSequence || 1);
  const latestPayload = {
    schema_version: 'telemetry.v1',
    run_id: `demo-${compactStamp}`,
    event_id: `evt-${seq.toString(16).padStart(8, '0')}`,
    cell_id: sampleCell.cell_id,
    sequence: seq,
    event_time: nowIso,
    temperature_c: Number((liveWeather.tempC ?? 30.5).toFixed(2)),
    humidity_pct: Number((liveWeather.humidityPct ?? 74.0).toFixed(1)),
    solar_mj_m2: Number((liveWeather.solarMjM2 ?? 21.0).toFixed(2)),
    rain_mm: Number((liveWeather.rainMm ?? 0.0).toFixed(2)),
    source: store.dataSourceMode === 'SYNTHETIC' ? 'SYNTHETIC_EDGE' : 'WOKWI'
  };

  const numLayers = dl4jMeta?.architecture?.num_layers || 2;
  const hiddenSize = dl4jMeta?.architecture?.hidden_size || 64;
  const inputSize = dl4jMeta?.architecture?.input_size || 14;
  const seqLen = dl4jMeta?.architecture?.sequence_length || 7;

  res.json({
    status: 'SUCCESS',
    architecture: {
      stream_source: 'Wokwi ESP32 + FAO-56 Grounded Physical Simulator',
      broker: 'Apache Kafka (sensor-telemetry / daily-features / DLQ)',
      stream_processor: 'Apache Spark 3.5 Structured Streaming (24h window, 2h/4h watermark)',
      inference_engine: 'Hybrid 3×3 (RF Direct/Residual + DL4J LSTM + Linear Residual)',
      storage: 'SQLite WAL (Demo) / Parquet Lakehouse (K5)',
      outbox_relay: 'Transactional Outbox -> SSE Broadcaster',
      fanout_layer: 'Express SSE Broadcaster (/api/v1/predictions/stream)'
    },
    model_specs: {
      strategy: 'depth_horizon_specialized_hybrid',
      runtime: 'JVM • DL4J + RF',
      artifacts_count: 4,
      artifacts: [
        'rf_direct_trees.json',
        'rf_residual_trees.json',
        'dl4j_swvl1_t2_weights.json',
        'linear_residual_swvl1_t3.json'
      ],
      training_dataset: 'ERA5-Land 2018–2025 (116 ô)',
      architecture_summary: `RF (7/9) • LSTM ${numLayers}×${hiddenSize} • Linear`,
      input_features: `55 tabular (RF) • ${inputSize}×${seqLen}d (LSTM)`,
      validation_rmse: dl4jMeta?.selection?.validation_rmse ?? 0.028624,
      selected_on: dl4jMeta?.selection?.selected_on ?? 'validation_2023'
    },
    latest_payload: latestPayload,
    provenance: {
      physics_engine: 'FAO-56 Soil Water Balance (Alluvial/Clay parameters)',
      microclimate_provider: 'Open-Meteo Live API'
    },
    telemetry: stats
  });
};

exports.getCurrentWeather = async (req, res) => {
  const province = req.query.province || 'An Giang';
  const cellId = req.query.cell_id || 'CELL_000';
  const cell = store.cellsMap.get(cellId) || { province, cell_id: cellId };
  
  if (store.dataSourceMode === 'SYNTHETIC' && store.syntheticWeather) {
    return res.json({
      status: 'SUCCESS',
      cell_id: cell.cell_id,
      province: cell.province,
      mode: 'SYNTHETIC',
      weather: {
        ...store.syntheticWeather,
        temperature: store.syntheticWeather.tempC,
        relative_humidity: store.syntheticWeather.humidityPct,
        et0_daily_fao56: store.syntheticWeather.et0_daily_fao56,
        et0: store.syntheticWeather.et0,
        source: store.syntheticWeather.source
      }
    });
  }
  
  try {
    const weather = await weatherService.getWeatherForCell(cell);
    const model = store.faoModels.get(cell.cell_id);
    const et0 = model ? Number(model.calculateET0(weather.tempC, weather.humidityPct, weather.solarMjM2, weather.windKmh).toFixed(1)) : 4.5;

    res.json({
      status: 'SUCCESS',
      cell_id: cell.cell_id,
      province: cell.province,
      weather: {
        ...weather,
        temperature: weather.tempC,
        relative_humidity: weather.humidityPct,
        et0_daily_fao56: et0,
        et0: et0
      }
    });
  } catch (err) {
    res.status(500).json({ status: 'ERROR', message: err.message });
  }
};

exports.simulateRevision = async (req, res) => {
  const cellId = req.body.cell_id || 'CELL_000';
  const irrigationMm = Number(req.body.irrigation_mm || 0.0);
  
  try {
    // Grounded Physical FAO-56 Simulation Step with Live Weather
    const dto = await store.stepPhysicalSimulation(cellId, 2.0, irrigationMm);
    const result = store.persistPrediction(dto);
    
    res.json({
      status: 'SUCCESS',
      message: `Revision ${dto.feature_revision} simulated via FAO-56 physical balance & persisted atomically`,
      result: result,
      prediction: dto
    });
  } catch (err) {
    console.error(`[SimulateRevision Error] ${err.message}`);
    res.status(500).json({ status: 'ERROR', message: err.message });
  }
};


exports.getDataMode = (req, res) => {
  res.json({
    status: 'SUCCESS',
    mode: store.dataSourceMode || 'REALTIME',
    active_scenario: store.activeScenario || null,
    canal_salinity: store.canalSalinity || 0.18,
    synthetic_weather: store.syntheticWeather || null
  });
};

exports.setDataMode = (req, res) => {
  const { mode, scenario, cell_id } = req.body || {};
  if (mode === 'SYNTHETIC') {
    const sc = scenario || 'EXTREME_DRY';
    const result = store.applyScenario(sc, cell_id || 'CELL_024');
    return res.json(result);
  } else {
    const result = store.resetToRealtime();
    return res.json(result);
  }
};

exports.triggerScenario = (req, res) => {
  const { scenario, cell_id } = req.body || {};
  if (!scenario || !['EXTREME_DRY', 'HEAVY_RAIN', 'SALINE_SURGE'].includes(scenario)) {
    return res.status(400).json({ status: 'ERROR', message: 'Invalid scenario. Must be EXTREME_DRY, HEAVY_RAIN, or SALINE_SURGE' });
  }

  const result = store.applyScenario(scenario, cell_id || 'CELL_024');
  res.json(result);
};
