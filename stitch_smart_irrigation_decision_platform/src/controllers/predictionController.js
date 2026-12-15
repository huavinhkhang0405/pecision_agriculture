const store = require('../data/data_store');

exports.getLatest = (req, res) => {
  const cellId = req.query.cell_id || 'CELL_000';
  const tomorrow = new Date(Date.now() + 86400000).toISOString().split('T')[0];
  const headKey = `${cellId}|${tomorrow}`;
  const head = store.forecastHeads.get(headKey);
  
  if (!head || !head.current_prediction_event_id) {
    return res.status(404).json({ status: 'ERROR', message: `No forecast found for ${cellId}` });
  }
  
  const pred = store.predictions.get(head.current_prediction_event_id);
  const cell = store.cellsMap.get(cellId);
  const valve = store.valveStates.get(cellId) || { state: 'CLOSED', flow_rate_m3h: 0 };
  
  const remSec = (valve.state === 'OPEN' && valve.estimated_finish_at)
    ? Math.max(0, Math.round((new Date(valve.estimated_finish_at).getTime() - Date.now()) / 1000))
    : (valve.remaining_seconds != null ? valve.remaining_seconds : 0);

  res.setHeader('Cache-Control', 'no-cache');
  res.json({
    status: 'SUCCESS',
    cell: cell,
    valve_state: valve.state,
    valve: {
      state: valve.state,
      flow_rate_m3h: valve.flow_rate_m3h || 0,
      delivered_mm: valve.delivered_mm || 0,
      target_dosage_mm: valve.target_dosage_mm || 0,
      duration_seconds: valve.duration_seconds || 0,
      remaining_seconds: remSec,
      field_estimated_minutes: valve.field_estimated_minutes || 0,
      initial_moisture: valve.initial_moisture || 0,
      opened_at: valve.opened_at,
      estimated_finish_at: valve.estimated_finish_at
    },
    flow_rate_m3h: valve.flow_rate_m3h,
    prediction: pred
  });
};

exports.getGrid = (req, res) => {
  const grid = store.getGridSnapshot();
  const etag = `"grid-${Date.now() - (Date.now() % 5000)}"`;
  
  res.setHeader('ETag', etag);
  res.setHeader('Cache-Control', 'public, max-age=5');
  res.json({
    status: 'SUCCESS',
    timestamp: new Date().toISOString(),
    total_active_cells: grid.length,
    summary: {
      optimal: grid.filter(g => g.prediction && g.prediction.status === 'OPTIMAL').length,
      watch: grid.filter(g => g.prediction && g.prediction.status === 'WATCH').length,
      critical: grid.filter(g => g.prediction && g.prediction.status === 'CRITICAL').length
    },
    data: grid
  });
};

exports.getHistory = (req, res) => {
  const cellId = req.query.cell_id || 'CELL_000';
  const days = parseInt(req.query.days, 10) || 30;
  const report = store.getCellHistoryReport(cellId, Math.min(days, 90));

  res.json({
    status: 'SUCCESS',
    cell_id: cellId,
    days_requested: days,
    cell: report.cell,
    district: report.district,
    soil_type: report.soil_type,
    canal_system: report.canal_system,
    province: report.province,
    metrics: report.metrics,
    mae: report.metrics.mae,
    rmse: report.metrics.rmse,
    r2_score: report.metrics.r2_score,
    savings: report.savings,
    events: report.events,
    data: report.data
  });
};