const store = require('../data/data_store');
const telegramService = require('../services/telegramService');

exports.getMatrix = (req, res) => {
  const grid = store.getGridSnapshot();
  
  // Sort priority: CRITICAL -> WATCH -> OPTIMAL
  const priorityMap = { 'CRITICAL': 1, 'WATCH': 2, 'OPTIMAL': 3 };
  const sorted = [...grid].sort((a, b) => {
    const pA = a.prediction ? priorityMap[a.prediction.status] || 4 : 4;
    const pB = b.prediction ? priorityMap[b.prediction.status] || 4 : 4;
    return pA - pB;
  });

  res.json({
    status: 'SUCCESS',
    agronomic_profile: 'MEKONG_RICE_AWD_ADVISORY',
    profile_description: 'Quy trình tưới ngập khô xen kẽ (AWD) cho lúa ĐBSCL vụ Đông Xuân / Hè Thu',
    thresholds: {
      dry_threshold_vwc: 0.25,
      marginal_threshold_vwc: 0.30,
      saturation_capacity_vwc: 0.45
    },
    total_cells: sorted.length,
    urgent_actions_count: sorted.filter(s => s.prediction && s.prediction.status === 'CRITICAL').length,
    data: sorted
  });
};

exports.actuateValve = async (req, res) => {
  const { cell_id, valve_state } = req.body;
  if (!cell_id || !['OPEN', 'CLOSED'].includes(valve_state)) {
    return res.status(400).json({ status: 'ERROR', message: 'Invalid cell_id or valve_state (must be OPEN or CLOSED)' });
  }

  try {
    const valveData = await store.actuateValve(cell_id, valve_state);
    res.json({
      status: 'SUCCESS',
      message: `Van tại Ô ${cell_id} đã được điều khiển: ${valve_state}`,
      data: valveData
    });
  } catch (err) {
    console.error('Error actuating valve:', err);
    res.status(500).json({ status: 'ERROR', message: err.message });
  }
};

exports.acknowledgeAlert = (req, res) => {
  const alertId = req.params.id;
  const alert = store.alerts.get(alertId);
  if (!alert) {
    return res.status(404).json({ status: 'ERROR', message: `Alert ${alertId} not found` });
  }
  alert.status = 'ACKNOWLEDGED';
  alert.acknowledged_at = new Date().toISOString();
  alert.acknowledged_by = 'OPERATOR_DISPATCH';
  
  res.json({ status: 'SUCCESS', data: alert });
};

// Telegram Integration Endpoints
exports.getTelegramStatus = (req, res) => {
  res.json({
    status: 'SUCCESS',
    data: {
      bot_username: 'MekongIrrigationBot',
      bot_url: 'https://t.me/MekongIrrigationBot',
      is_configured: !!telegramService.chatId,
      chat_id: telegramService.chatId ? `${telegramService.chatId.substring(0, 4)}****` : null,
      full_chat_id: telegramService.chatId,
      recent_messages: telegramService.messageHistory.slice(0, 10)
    }
  });
};

exports.testTelegram = async (req, res) => {
  const testMsg = 
    `🔔 <b>[KIỂM TRA KẾT NỐI BOT TELEGRAM MEKONG DSS]</b>

` +
    `🌾 Xin chào! Đây là thông báo kiểm tra từ Hệ thống Giám sát & Điều phối Tưới thông minh ĐBSCL.
` +
    `⏱️ Thời gian: ${new Date().toLocaleTimeString('vi-VN')} - ${new Date().toLocaleDateString('vi-VN')}
` +
    `📡 Kênh truyền thông: Hoạt động bình thường.

` +
    `✅ Bạn sẽ nhận được cảnh báo tự động khi các ô ruộng tại An Giang và Đồng Tháp có bất thường về độ ẩm!`;

  const result = await telegramService.sendMessage(testMsg);
  res.json({
    status: result.success ? 'SUCCESS' : 'WARNING',
    message: result.success 
      ? 'Đã gửi thông báo kiểm tra tới Telegram thành công!' 
      : (result.reason === 'NO_CHAT_ID' 
          ? 'Bot đã sẵn sàng! Vui lòng mở Telegram, tìm @MekongIrrigationBot và gửi /start để kích hoạt nhận tin.' 
          : `Lỗi gửi Telegram: ${result.reason}`),
    result
  });
};

exports.configureTelegram = (req, res) => {
  const { chat_id } = req.body;
  if (!chat_id) {
    return res.status(400).json({ status: 'ERROR', message: 'Thiếu chat_id' });
  }
  telegramService.setChatId(chat_id);
  res.json({
    status: 'SUCCESS',
    message: `Đã cấu hình Chat ID: ${chat_id}`,
    chat_id
  });
};

exports.triggerDroughtAlert = (req, res) => {
  const cellId = req.body.cell_id || 'CELL_035';
  const cell = store.cellsMap.get(cellId) || store.cells[0];
  const pred = store.getLatestPrediction(cellId) || {
    predicted_rootzone_moisture: 0.246,
    recommended_irrigation_mm: 35.0,
    status: 'CRITICAL'
  };
  const isDongThap = (cell.province || '').toLowerCase().includes('dong thap');
  const crop = isDongThap 
    ? { variety: 'Lúa ST25', stage: 'Ngày thứ 48 (Làm đòng)' }
    : { variety: 'Lúa OM18', stage: 'Ngày thứ 42 (Đẻ nhánh rộ)' };

  telegramService.notifyDroughtCritical(cell, pred, crop);
  res.json({
    status: 'SUCCESS',
    message: `Đã phát cảnh báo hạn khẩn cấp cho ${cellId} qua Telegram`,
    cell_id: cellId
  });
};

exports.getIrrigationHistory = (req, res) => {
  const limit = req.query.limit ? parseInt(req.query.limit, 10) : 50;
  const cellId = req.query.cell_id || null;
  const history = store.getIrrigationHistory(limit, cellId);
  res.json({
    status: 'SUCCESS',
    storage: {
      engine: 'SQLite (node:sqlite WAL)',
      enabled: !!(store.sqlite && store.sqlite.enabled),
      db_path: store.sqlite ? store.sqlite.dbPath : null
    },
    count: history.length,
    data: history
  });
};
