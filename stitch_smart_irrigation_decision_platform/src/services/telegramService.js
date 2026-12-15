const fs = require('fs');
const path = require('path');
const https = require('https');

class TelegramService {
  constructor() {
    this.botToken = this.resolveToken();
    this.chatId = this.resolveChatId();
    this.lastUpdateId = 0;
    this.isPolling = false;
    this.configPath = path.join(__dirname, '..', 'data', 'telegram_config.json');
    this.messageHistory = [];
    
    this.loadConfig();
    if (this.botToken) {
      console.log(`[TelegramService] Initialized with token: ${this.botToken.substring(0, 10)}...`);
      this.startPolling();
    } else {
      console.warn('[TelegramService] No BOT_API token found in .env or environment');
    }
  }

  resolveToken() {
    if (process.env.BOT_API) return process.env.BOT_API.trim();
    if (process.env.TELEGRAM_BOT_TOKEN) return process.env.TELEGRAM_BOT_TOKEN.trim();

    // Check multiple .env locations
    const candidatePaths = [
      path.join(__dirname, '..', '..', '..', '.env'),
      path.join(__dirname, '..', '..', '.env'),
      '/home/rockyhua/projects/pecision_agriculture/.env',
      '\\\\wsl$\\Ubuntu\\home\\rockyhua\\projects\\pecision_agriculture\\.env'
    ];

    for (const p of candidatePaths) {
      try {
        if (fs.existsSync(p)) {
          const content = fs.readFileSync(p, 'utf8');
          for (const line of content.split('\n')) {
            const trimmed = line.trim();
            if (trimmed && !trimmed.startsWith('#')) {
              const eq = trimmed.indexOf('=');
              if (eq !== -1) {
                const key = trimmed.slice(0, eq).trim();
                const val = trimmed.slice(eq + 1).trim();
                if (key === 'BOT_API' || key === 'TELEGRAM_BOT_TOKEN') {
                  return val;
                }
              }
            }
          }
        }
      } catch (e) {}
    }
    return '8074983331:AAG1ylFkKgpzpfp2znigX0gt7SNMCAoTeSM';
  }

  resolveChatId() {
    if (process.env.TELEGRAM_CHAT_ID) return process.env.TELEGRAM_CHAT_ID.trim();
    return null;
  }

  loadConfig() {
    try {
      if (fs.existsSync(this.configPath)) {
        const raw = fs.readFileSync(this.configPath, 'utf8');
        const json = JSON.parse(raw);
        if (json.chatId) this.chatId = json.chatId;
        if (json.lastUpdateId) this.lastUpdateId = json.lastUpdateId;
        console.log(`[TelegramService] Loaded saved chatId: ${this.chatId}`);
      }
    } catch (e) {}
  }

  saveConfig() {
    try {
      const data = {
        chatId: this.chatId,
        lastUpdateId: this.lastUpdateId,
        updatedAt: new Date().toISOString()
      };
      fs.writeFileSync(this.configPath, JSON.stringify(data, null, 2), 'utf8');
    } catch (e) {}
  }

  setChatId(id) {
    this.chatId = String(id).trim();
    this.saveConfig();
    console.log(`[TelegramService] Chat ID explicitly set to: ${this.chatId}`);
  }

  startPolling() {
    if (this.isPolling) return;
    this.isPolling = true;

    // Check updates every 4 seconds
    setInterval(() => this.pollUpdates(), 4000);
    this.pollUpdates(); // Initial immediate poll
  }

  pollUpdates() {
    if (!this.botToken) return;

    const offsetParam = this.lastUpdateId > 0 ? `?offset=${this.lastUpdateId + 1}&timeout=2` : `?timeout=2`;
    const url = `https://api.telegram.org/bot${this.botToken}/getUpdates${offsetParam}`;

    https.get(url, (res) => {
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => {
        try {
          if (res.statusCode !== 200) return;
          const json = JSON.parse(data);
          if (json.ok && Array.isArray(json.result) && json.result.length > 0) {
            for (const upd of json.result) {
              if (upd.update_id > this.lastUpdateId) {
                this.lastUpdateId = upd.update_id;
              }
              const msg = upd.message || upd.channel_post;
              if (msg && msg.chat && msg.chat.id) {
                const newChatId = String(msg.chat.id);
                const firstName = (msg.from && (msg.from.first_name || msg.from.username)) || 'Cán bộ Nông nghiệp';
                const isNew = this.chatId !== newChatId;
                
                this.chatId = newChatId;
                this.saveConfig();

                if (isNew || (msg.text && msg.text.startsWith('/start'))) {
                  this.sendMessage(
                    `✅ <b>KẾT NỐI THÀNH CÔNG VỚI MEKONG HYDRO-AI DSS!</b>\n\n` +
                    `🌾 Xin chào <b>${firstName}</b> (ID: <code>${newChatId}</code>)!\n\n` +
                    `Hệ thống giám sát điều phối tưới thông minh Đồng bằng Sông Cửu Long đã liên kết với tài khoản Telegram của bạn.\n\n` +
                    `🔔 <b>Bạn sẽ tự động nhận được:</b>\n` +
                    `• Cảnh báo hạn khẩn cấp khi vùng rễ ô ruộng rơi xuống &lt; 25% VWC.\n` +
                    `• Thông báo khi kích hoạt van tưới tự động (SCADA).\n` +
                    `• Báo cáo tưới hoàn tất thành công khi đất phục hồi về trạng thái tối ưu.\n` +
                    `• Cảnh báo xâm nhập mặn nếu phát hiện nước kênh &gt; 1.0 g/L.`
                  );
                }
              }
            }
          }
        } catch (e) {}
      });
    }).on('error', () => {});
  }

  async sendMessage(htmlText) {
    if (!this.botToken) {
      console.warn('[TelegramService] Cannot send: botToken not configured');
      return { success: false, reason: 'NO_TOKEN' };
    }

    // Save to in-memory history
    this.messageHistory.unshift({
      text: htmlText,
      timestamp: new Date().toISOString(),
      sent: !!this.chatId
    });
    if (this.messageHistory.length > 30) this.messageHistory.pop();

    if (!this.chatId) {
      console.log('[TelegramService] Alert queued. Waiting for user to send /start to @MekongIrrigationBot');
      return { success: false, reason: 'NO_CHAT_ID', queuedText: htmlText };
    }

    return new Promise((resolve) => {
      const payload = JSON.stringify({
        chat_id: this.chatId,
        text: htmlText,
        parse_mode: 'HTML',
        disable_web_page_preview: true
      });

      const options = {
        hostname: 'api.telegram.org',
        port: 443,
        path: `/bot${this.botToken}/sendMessage`,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload)
        }
      };

      const req = https.request(options, (res) => {
        let resp = '';
        res.on('data', chunk => resp += chunk);
        res.on('end', () => {
          try {
            const json = JSON.parse(resp);
            if (json.ok) {
              resolve({ success: true, messageId: json.result.message_id });
            } else {
              console.warn('[TelegramService] Telegram error:', json.description);
              resolve({ success: false, reason: json.description });
            }
          } catch (e) {
            resolve({ success: false, reason: 'PARSE_ERROR' });
          }
        });
      });

      req.on('error', (err) => {
        console.error('[TelegramService] Request error:', err.message);
        resolve({ success: false, reason: err.message });
      });

      req.write(payload);
      req.end();
    });
  }

  // 1. Cảnh báo khẩn cấp khi vùng rễ rơi vào hạn (< 25% VWC)
  notifyDroughtCritical(cell, pred, crop = {}) {
    const rootPct = (pred.predicted_rootzone_moisture * 100).toFixed(1);
    const recMm = pred.recommended_irrigation_mm || 30.0;
    const variety = crop.variety || 'Lúa thuần ĐBSCL';
    const stage = crop.stage || 'Làm đòng';
    const canal = cell.canal_system || 'Kênh thủy lợi nội đồng';

    const msg = 
      `🚨 <b>[CẢNH BÁO NÔNG HỌC KHẨN CẤP - THIẾU ẨM VÙNG RỄ]</b>\n\n` +
      `📍 <b>Trạm Pilot:</b> <code>${cell.cell_id}</code> (#${cell.research_cell_id || '01'})\n` +
      `🗺️ <b>Vùng canh tác:</b> ${cell.province} (${cell.soil_type || 'Đất phù sa'})\n` +
      `🌾 <b>Giống lúa:</b> <b>${variety}</b> • ${stage}\n` +
      `💧 <b>Độ ẩm rễ hiện tại:</b> <b style="color:red">${rootPct}% VWC</b> ⚠️ (Dưới ngưỡng AWD 25.0%)\n` +
      `📈 <b>Nguy cơ:</b> Tiệm cận ngưỡng héo cây trồng, suy giảm phân hóa đòng\n` +
      `🎯 <b>Chỉ định cấp bù:</b> <b>${recMm} mm</b> nước ngọt từ <i>${canal}</i>\n` +
      `⏱️ <b>Thời gian ghi nhận:</b> ${new Date().toLocaleTimeString('vi-VN')} (${new Date().toLocaleDateString('vi-VN')})\n\n` +
      `👉 <i>Vui lòng truy cập hệ thống Mekong DSS để xác nhận kích hoạt van tưới tự động.</i>`;

    return this.sendMessage(msg);
  }

  // 2. Thông báo khi kích hoạt mở van SCADA
  notifyIrrigationStarted(cell, targetMm, initialMoisture) {
    const canal = cell.canal_system || 'Kênh thủy lợi nội đồng';
    const initPct = (initialMoisture * 100).toFixed(1);

    const msg = 
      `🚰 <b>[KÍCH HOẠT VAN TƯỚI TỰ ĐỘNG - SCADA ONLINE]</b>\n\n` +
      `📍 <b>Trạm Pilot:</b> <code>${cell.cell_id}</code> (${cell.province})\n` +
      `💧 <b>Ẩm độ rễ ban đầu:</b> ${initPct}% VWC\n` +
      `⚡ <b>Trạng thái van:</b> <b>ĐANG MỞ (OPEN)</b>\n` +
      `🌊 <b>Lưu lượng thiết kế:</b> 120.0 m³/h\n` +
      `🎯 <b>Định mức chỉ định:</b> <b>${targetMm} mm</b> nước ngọt\n` +
      `🏞️ <b>Nguồn cấp:</b> ${canal}\n` +
      `⏳ <i>Hệ thống IoT đang xả nước và thẩm thấu qua các tầng rễ SWVL1-SWVL2...</i>`;

    return this.sendMessage(msg);
  }

  // 3. Thông báo khi tưới xong thành công (đất hồi phục)
  notifyIrrigationCompleted(cell, initialMoisture, finalMoisture, totalMm, durationSec = 15) {
    const initPct = (initialMoisture * 100).toFixed(1);
    const finPct = (finalMoisture * 100).toFixed(1);

    const msg = 
      `✅ <b>[TƯỚI NƯỚC HOÀN TẤT THÀNH CÔNG - ĐẤT ĐÃ PHỤC HỒI]</b>\n\n` +
      `📍 <b>Trạm Pilot:</b> <code>${cell.cell_id}</code> (${cell.province})\n` +
      `📈 <b>Độ ẩm rễ sau tưới:</b> <b>${finPct}% VWC</b> (Phục hồi từ ${initPct}%)\n` +
      `🌿 <b>Trạng thái nông học:</b> <b style="color:green">ĐỦ ẨM TỐI ƯU (OPTIMAL)</b>\n` +
      `🔒 <b>Khóa van SCADA:</b> <b>TỰ ĐỘNG KHÓA AN TOÀN (CLOSED)</b>\n` +
      `💧 <b>Tổng lượng nước đã cấp:</b> <b>${totalMm} mm</b>\n` +
      `🌾 <b>Đánh giá:</b> Rễ lúa đã hấp thụ đủ nước ngọt, an toàn sinh trưởng, chuyển tiếp chu kỳ phơi khô AWD.\n` +
      `⏱️ <b>Thời điểm hoàn tất:</b> ${new Date().toLocaleTimeString('vi-VN')}`;

    return this.sendMessage(msg);
  }

  // 4. Thông báo khóa van thủ công
  notifyIrrigationStopped(cell, deliveredMm, currentMoisture) {
    const curPct = (currentMoisture * 100).toFixed(1);

    const msg = 
      `⏹️ <b>[KHÓA VAN TƯỚI THỦ CÔNG - SCADA]</b>\n\n` +
      `📍 <b>Trạm Pilot:</b> <code>${cell.cell_id}</code> (${cell.province})\n` +
      `🔒 <b>Trạng thái van:</b> <b>ĐÃ ĐÓNG (CLOSED)</b>\n` +
      `💧 <b>Lượng nước đã cấp vào ruộng:</b> ${deliveredMm} mm\n` +
      `📊 <b>Ẩm độ rễ hiện tại:</b> ${curPct}% VWC`;

    return this.sendMessage(msg);
  }

  // 5. Cảnh báo lỗi bất thường (ví dụ kênh nhiễm mặn)
  notifyIrrigationAborted(cell, reason) {
    const msg = 
      `❌ <b>[CẢNH BÁO: LỖI VẬN HÀNH VAN TƯỚI BẤT THƯỜNG]</b>\n\n` +
      `📍 <b>Trạm Pilot:</b> <code>${cell.cell_id}</code> (${cell.province})\n` +
      `⚠️ <b>Sự cố:</b> ${reason}\n` +
      `🛑 <b>Xử lý khẩn cấp:</b> SCADA đã tự động ngắt van bơm để bảo vệ cây trồng.\n` +
      `👨‍🌾 <i>Cán bộ kỹ thuật vui lòng kiểm tra trực địa.</i>`;

    return this.sendMessage(msg);
  }

  // 6. Cảnh báo xâm nhập mặn tăng vọt (Kịch bản giả lập Wokwi SIM-01)
  notifyHeavyRainFlood(rainMm = 85.0, soilMoisture = 0.482, location = 'Thoại Sơn') {
    const msg = 
      `⛈️ <b>[CẢNH BÁO MƯA BÃO CỰC ĐOAN & NGUY CƠ NGẬP ÚNG]</b>\n\n` +
      `📍 <b>Khu vực ảnh hưởng:</b> Phân khu Thủy văn ${location} (An Giang)\n` +
      `🌧️ <b>Lượng mưa tích lũy:</b> <b>${rainMm.toFixed(1)} mm / 2h</b>\n` +
      `🌊 <b>Độ ẩm tầng rễ:</b> <b>${(soilMoisture * 100).toFixed(1)}% VWC</b> (Trạng thái đất bão hòa nước)\n` +
      `⚠️ <b>Cảnh báo nông học:</b> Nguy cơ ngập úng và thối rễ mầm Lúa OM18.\n` +
      `🛑 <b>Lệnh điều phối AI:</b>\n` +
      `  • <b>NGẮT 100% NHU CẦU TƯỚI</b> trong 72 giờ tới.\n` +
      `  • <b>KÍCH HOẠT MỞ CỐNG TIÊU THOÁT NƯỚC</b> nội đồng ra Kênh Thoại Hà.\n\n` +
      `📡 <i>Hệ thống Mekong Hydro-AI DSS • Giám sát tự động 24/7</i>`;
    return this.sendMessage(msg);
  }

  notifySalineSurge(salinityGl = 3.85) {
    const msg = 
      `🚨 <b>[BÁO ĐỘNG XÂM NHẬP MẶN: KÊNH CẤP VƯỢT NGƯỠNG AN TOÀN]</b>\n\n` +
      `🌊 <b>Hành lang thủy lợi:</b> Kênh Vĩnh Tế / Kênh Thoại Hà (An Giang - Kiên Giang)\n` +
      `⚡ <b>Độ mặn đo đạc:</b> <b>${salinityGl.toFixed(2)} g/L</b> (Ngưỡng an toàn: &lt; 2.0 g/L)\n` +
      `🛑 <b>Hành động tự động:</b> <b>ĐÃ TỰ ĐỘNG KHÓA 100% CỤM VAN LẤY NƯỚC NỘI ĐỒNG</b>\n` +
      `🌾 <b>Mục tiêu bảo vệ:</b> Ngăn nước mặn xâm nhập phá hủy rễ lúa OM18/ST25 và gây nhiễm mặn tầng đất AWD.\n` +
      `⏱️ <b>Thời điểm cảnh báo:</b> ${new Date().toLocaleTimeString('vi-VN')}`;

    return this.sendMessage(msg);
  }

}

module.exports = new TelegramService();
