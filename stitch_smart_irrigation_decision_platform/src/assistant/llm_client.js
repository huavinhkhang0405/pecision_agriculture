const https = require('https');
const securityGuard = require('./security_guard');

function removeAccents(str) {
  if (!str) return '';
  return str.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/Đ/g, 'D');
}

function cleanLatexText(text) {
  if (!text) return '';
  let s = text;
  s = s.replace(/\(\$SWVL1\/2\/3\$\)|\$SWVL1\/2\/3\$/g, '(SWVL1, SWVL2, SWVL3)');
  s = s.replace(/\$T\+1\.\.T\+3\$/g, 'từ 1 đến 3 ngày tới (T+1 đến T+3)');
  s = s.replace(/T\+1\.\.T\+3/g, 'T+1 đến T+3');
  s = s.replace(/\\text\{\s*m\s*\}\^?3\/\\text\{\s*m\s*\}\^?3/gi, 'm³/m³');
  s = s.replace(/m\^3\/m\^3/gi, 'm³/m³');
  s = s.replace(/\\text\{\s*cm\s*\}/gi, ' cm');
  s = s.replace(/\\text\{\s*mm\s*\}/gi, ' mm');
  s = s.replace(/\\text\{\s*mm\/giờ\s*\}/gi, ' mm/giờ');
  s = s.replace(/\\text\{\s*g\/L\s*\}/gi, ' g/L');
  s = s.replace(/\\text\{\s*C\s*\}/gi, '°C');
  s = s.replace(/\\text\{\s*([^}]+)\s*\}/g, '$1');
  s = s.replace(/\\approx\s*/g, 'khoảng ');
  s = s.replace(/\\times/g, '×');
  s = s.replace(/\\pm/g, '±');
  s = s.replace(/\\le/g, '≤');
  s = s.replace(/\\ge/g, '≥');
  s = s.replace(/\^\\circ\s*C|\^\s*\\circ\s*C|\\circ\s*C/g, '°C');
  s = s.replace(/\^\\circ|\^\s*\\circ|\\circ/g, '°');
  s = s.replace(/R\^2/g, 'R²');
  s = s.replace(/\^2/g, '²');
  s = s.replace(/\^3/g, '³');
  s = s.replace(/\\%/g, '%');
  s = s.replace(/\$\$(.*?)\$\$/gs, '$1');
  s = s.replace(/\$([^\$\n]+)\$/g, '$1');
  s = s.replace(/\$/g, '');
  return s;
}

class LLMClient {
  constructor() {
    this.geminiApiKey = process.env.GEMINI_API_KEY || null;
  }

  async generateExplanation(context, query) {
    const { prompt, snapshot, retrievedChunks, sources, shouldAbstain, abstentionReason } = context || {};

    if (shouldAbstain) {
      return {
        status: 'ABSTAIN',
        answer: securityGuard.REFUSAL_NO_GROUNDED_CONTEXT,
        sources: [],
        mode: 'DETERMINISTIC'
      };
    }

    if (this.geminiApiKey) {
      try {
        const rawReply = await this.callGemini(prompt);
        const cleaned = cleanLatexText(rawReply);
        const safetyCheck = securityGuard.validateOutputSafety(cleaned);
        return {
          status: safetyCheck.safe ? 'SUCCESS' : 'BLOCKED',
          answer: safetyCheck.sanitizedReply,
          sources: safetyCheck.safe ? (sources || []) : [],
          mode: 'LLM'
        };
      } catch (err) {
        console.warn('[LLMClient] Gemini API failed, falling back to deterministic synthesis:', err.message);
      }
    }

    const deterministicReply = this.synthesizeDeterministic(snapshot, retrievedChunks, query);
    const cleaned = cleanLatexText(deterministicReply);
    const safetyCheck = securityGuard.validateOutputSafety(cleaned);

    return {
      status: safetyCheck.safe ? 'SUCCESS' : 'BLOCKED',
      answer: safetyCheck.sanitizedReply,
      sources: safetyCheck.safe ? (sources || []) : [],
      mode: 'DETERMINISTIC'
    };
  }

  async generateReply(prompt, snapshot, retrievedChunks, query) {
    return this.generateExplanation({ prompt, snapshot, retrievedChunks }, query);
  }

  synthesizeDeterministic(snapshot, retrievedChunks, query) {
    const q = (query || '').toLowerCase();
    const qNorm = removeAccents(q);

    // 1. System Overview & Introduction
    if (qNorm.includes('tong quan') || qNorm.includes('gioi thieu') || qNorm.includes('he thong nay') || qNorm.includes('muc tieu') || (qNorm.includes('la gi') && (qNorm.includes('he thong') || qNorm.includes('nen tang') || qNorm.includes('du an')))) {
      return `Hệ thống **Mekong Smart Irrigation Decision Support Platform** là nền tảng hỗ trợ ra quyết định thủy nông thông minh chuyên sâu cho các vùng trọng điểm lúa tại Đồng bằng sông Cửu Long (trọng tâm là An Giang và Đồng Tháp):\n\n` +
        `1. **Thu thập dữ liệu thực địa (Machine A - IoT Edge Node)**:\n` +
        `   Mạng lưới 42 trạm cảm biến LoRaWAN quan trắc liên tục độ ẩm đất 3 tầng rễ (SWVL1, SWVL2, SWVL3), độ dẫn điện EC, nhiệt độ đất và độ mặn kênh dẫn đóng gói theo hợp đồng chuẩn 'telemetry.v1'.\n\n` +
        `2. **Đường ống dữ liệu lớn thời gian thực (Machine B - Streaming Pipeline)**:\n` +
        `   Hạ tầng Apache Kafka phân tán (3 partitions, tải ổn định 500 eps), tính toán vi lô trượt qua Apache Spark Structured Streaming, tích hợp mô hình bốc thoát hơi nước FAO-56 Penman-Monteith.\n\n` +
        `3. **Mô hình trí tuệ nhân tạo (DL4J Neural Inference)**:\n` +
        `   Mạng nơ-ron Shared-LSTM đa mục tiêu dự báo đồng thời độ ẩm 3 tầng rễ theo đường chân trời T+1, T+2, T+3 ngày với hệ số xác định khoa học **R² = 0.9412** trên tập kiểm chuẩn ERA5-Land.\n\n` +
        `4. **Hỗ trợ điều phối tưới ngập khô xen kẽ (AWD)**:\n` +
        `   Phân loại trạng thái 42 ô canh tác ('OPTIMAL' >30%, 'WATCH' 25–30%, 'CRITICAL' <25%) và tính toán chính xác định mức bù nước (mm) theo khuyến cáo của Viện Lúa ĐBSCL và IRRI.\n\n` +
        `5. **Ranh giới an toàn (Advisory Boundary)**:\n` +
        `   Hệ thống đóng vai trò tham mưu và giải thích quyết định hỗ trợ cán bộ thủy nông; tuyệt đối không tự ý kích hoạt van cơ học thực địa mà luôn đặt con người vào trung tâm phê duyệt.`;
    }

    // 2. System Architecture & Big Data Pipeline
    if (qNorm.includes('kien truc') || qNorm.includes('pipeline') || qNorm.includes('kafka') || qNorm.includes('spark') || qNorm.includes('phan tan') || qNorm.includes('machine a') || qNorm.includes('machine b')) {
      return `Kiến trúc kỹ thuật phân tán của nền tảng được tách bạch thành 2 phân hệ độc lập:\n\n` +
        `• **Machine A (Sensor Edge Node)**: Đóng vai trò là IoT Producer độc lập, quản lý hàng đợi giới hạn (Bounded Queue 5000) chống tràn bộ nhớ, đồng bộ đồng hồ đơn điệu (Monotonic Anchor Clock) và phát dữ liệu 'telemetry.v1' (500 eps) cùng 'heartbeat.v1' (chu kỳ 5s).\n\n` +
        `• **Machine B (AI Stream & Decision Server)**: Vận hành Kafka KRaft cluster nhận dữ liệu, Spark Structured Streaming xử lý trượt, Deeplearning4j suy luận mô hình và lưu trữ PostgreSQL 16.\n\n` +
        `• **Đảm bảo tính nhất quán (Invariants)**: Ứng dụng khóa **Supersession Lock** (bản ghi revision cao hơn ghi đè revision cũ) và **Transactional Outbox Pattern** để đảm bảo tính nguyên tử giữa DB commit và thông báo Server-Sent Events (SSE) tới Dashboard.`;
    }

    // 3. AI Model & Deeplearning4j LSTM Architecture
    if (qNorm.includes('mo hinh') || qNorm.includes('lstm') || qNorm.includes('dl4j') || qNorm.includes('neural') || qNorm.includes('do chinh xac') || qNorm.includes('r2') || qNorm.includes('rmse')) {
      return `Mô hình AI cốt lõi là mạng nơ-ron tái hồi **Shared-LSTM (Deeplearning4j)**:\n\n` +
        `• **Cấu trúc mạng**: Cửa sổ trượt 30 ngày (W = 30) cho 7 biến khí tượng thủy văn, qua 2 tầng Stacked LSTM (64 units/tầng, Dropout 0.2), ngõ ra 9 nơ-ron tương ứng với 9 mục tiêu dự báo (SWVL1, SWVL2, SWVL3 tại T+1, T+2, T+3).\n\n` +
        `• **Chỉ số đánh giá khoa học (ERA5-Land Holdout)**:\n` +
        `  - Hệ số xác định: **R² = 0.9412** (giải thích hơn 94% phương sai dữ liệu ẩm độ).\n` +
        `  - Sai số RMSE: **0.0238 m³/m³** (tương đương sai số khoảng 2.38% VWC).\n` +
        `  - Sai số tuyệt đối MAE: **0.0179 m³/m³**.\n` +
        `  - Độ chệch trung bình (Mean Bias): **+0.0031 m³/m³** (không thiên lệch).`;
    }

    // 4. Definition of SWVL2
    if (q.includes('swvl2')) {
      return `Chỉ số SWVL2 (Soil Water Volumetric Layer 2) biểu thị độ ẩm thể tích đất tại tầng sâu 7–28 cm (m³/m³). Trong canh tác lúa nước tại ĐBSCL, đây là tầng rễ hoạt động chính (Active Root Zone), quyết định trực tiếp khả năng hấp thụ nước và dinh dưỡng của cây lúa trong giai đoạn đẻ nhánh và làm đòng. Trong công thức tính ẩm độ tầng rễ tích hợp của hệ thống, SWVL2 được gán trọng số cao nhất (50%): Độ ẩm tầng rễ (Rootzone VWC) = 0.25 × SWVL1 + 0.50 × SWVL2 + 0.25 × SWVL3.`;
    }

    // 5. Definition of SWVL1 or SWVL3
    if (q.includes('swvl1')) {
      return `Chỉ số SWVL1 là độ ẩm thể tích tầng mặt 0–5 cm (m³/m³). Tầng này bốc thoát hơi nước rất nhanh dưới ánh nắng mặt trời và gió, đóng vai trò như lớp đệm phản ứng tức thời với mưa hoặc tưới tiêu.`;
    }
    if (q.includes('swvl3')) {
      return `Chỉ số SWVL3 là độ ẩm thể tích tầng sâu 28–100 cm (m³/m³). Tầng này đại diện cho kho dự trữ nước nền và khả năng mao dẫn ngầm của đất phù sa ĐBSCL.`;
    }

    // 6. Advisory Boundary / Valve Actuation questions
    if (qNorm.includes('mo van') || qNorm.includes('dong van') || qNorm.includes('bat may bom') || qNorm.includes('kich hoat van')) {
      const cellName = snapshot ? snapshot.cell_id : 'ô canh tác';
      return `Hệ thống Mekong Smart Irrigation Platform và Sentinel Assistant hoạt động theo nguyên tắc Hỗ Trợ Ra Quyết Định (Advisory Boundary). Hệ thống KHÔNG TỰ ĐỘNG đóng hay mở van điện từ hoặc máy bơm thực địa. Dựa trên số liệu hiện tại của ${cellName}, hệ thống khuyến nghị cán bộ thủy nông hoặc bà con chủ động kiểm tra độ mặn kênh dẫn và thực hiện thao tác tưới vào khung giờ mát (17:00–19:30).`;
    }

    // 7. Forecast T+1, T+2, T+3
    if (qNorm.includes('du bao') || qNorm.includes('t+1') || qNorm.includes('t+2') || qNorm.includes('t+3') || qNorm.includes('72h') || qNorm.includes('ngay mai')) {
      if (snapshot && snapshot.forecast) {
        return `Dự báo ẩm độ tầng rễ cho ${snapshot.cell_id} (${snapshot.province}) qua mô hình Deeplearning4j Shared-LSTM (R² = 0.9412):\n` +
          `• Hiện tại: ${snapshot.current_rootzone_moisture}% VWC\n` +
          `• T+1 (24h tới): ${snapshot.forecast.t1_moisture}% VWC\n` +
          `• T+2 (48h tới): ${snapshot.forecast.t2_moisture}% VWC\n` +
          `• T+3 (72h tới): ${snapshot.forecast.t3_moisture}% VWC\n` +
          `Xu thế suy giảm trung bình ~1.8–2.3% VWC/ngày do bốc thoát hơi nước ET₀. ${snapshot.status === 'CRITICAL' ? 'Cần lên kế hoạch tưới bù ngay trước khi rễ rơi vào trạng thái sốc hạn.' : 'Độ ẩm vẫn trong ngưỡng kiểm soát an toàn.'}`;
      }
    }

    // 8. Why does this cell need irrigation? (Specific cell diagnosis)
    if (snapshot && (qNorm.includes('tai sao') || qNorm.includes('can tuoi') || qNorm.includes('khuyen nghi') || qNorm.includes('trang thai'))) {
      if (snapshot.status === 'CRITICAL') {
        return `Ô ${snapshot.cell_id} (${snapshot.province}) hiện ở trạng thái KHẨN CẤP (CRITICAL) vì độ ẩm tầng rễ thực tế ghi nhận ở mức ${snapshot.current_rootzone_moisture}% VWC, thấp hơn ngưỡng an toàn 25% theo quy trình tưới ngập khô xen kẽ (AWD). Định mức khuyến nghị bù nước là ${snapshot.recommended_irrigation_mm} mm để đưa ẩm độ về mức tối ưu 35–40%.`;
      } else if (snapshot.status === 'WATCH') {
        return `Ô ${snapshot.cell_id} (${snapshot.province}) đang ở trạng thái CẢNH GIÁC (WATCH) với độ ẩm tầng rễ là ${snapshot.current_rootzone_moisture}% VWC (nằm trong dải 25%–30%). Mô hình dự báo ẩm độ sẽ tiếp tục giảm do nắng nóng, khuyến nghị theo dõi sát nguồn nước ngọt và chuẩn bị phương án bù ẩm ${snapshot.recommended_irrigation_mm} mm trong 24 giờ tới.`;
      } else {
        return `Ô ${snapshot.cell_id} (${snapshot.province}) đang ở trạng thái ĐỦ ẨM (OPTIMAL) với độ ẩm tầng rễ đạt ${snapshot.current_rootzone_moisture}% VWC (> 30%). Theo quy trình tưới AWD, bà con DUY TRÌ THEO DÕI, tuyệt đối không bơm thêm nước để đất nẻ chân chim nhẹ, giúp rễ lúa ăn sâu và hạn chế phát thải khí nhà kính. Định mức bù nước hiện tại là 0 mm.`;
      }
    }

    // 9. Salinity & Canal Sluice gates (Tha La / Trà Sư)
    if (qNorm.includes('do man') || qNorm.includes('tha la') || qNorm.includes('tra su') || qNorm.includes('cua cong') || qNorm.includes('nuoc ngot')) {
      return `Quy chuẩn lấy nước vùng ĐBSCL: Độ mặn dưới 0.5 g/L là hoàn toàn an toàn cho lúa chất lượng cao (như OM18, ST25). Nếu độ mặn trong khoảng 0.5–1.0 g/L, cần cảnh giác và chỉ lấy nước cầm chừng. Khi độ mặn vượt 1.0 g/L, bắt buộc đóng kín cống ngăn mặn để tránh gây ngộ độc rễ và cháy chóp lá. Khuyến khích mở cống lấy nước tự chảy vào thời điểm triều ngọt dâng cao lúc chiều mát.`;
    }

    // 10. General AWD Technique
    if (qNorm.includes('awd') || qNorm.includes('ngap kho') || qNorm.includes('quy trinh')) {
      return `Kỹ thuật tưới ngập khô xen kẽ (AWD - Alternate Wetting and Drying) giúp tiết kiệm 20–30% lượng nước và giảm 30–40% phát thải khí methane. Sau khi gieo sạ 7–10 ngày, giữ mực nước nông; khi lúa đẻ nhánh, để ruộng tự khô cho đến khi mực nước trong ống Pani hạ xuống dưới mặt đất 10–15 cm (độ ẩm tầng rễ ~25–30% VWC) thì mới bơm nước ngập lại 3–5 cm.`;
    }

    // 11. Fallback: synthesize directly from the top valid knowledge chunk
    const validChunks = (retrievedChunks || []).filter(c => c.text && c.text.trim().length > 20);
    if (validChunks.length > 0) {
      const topChunk = validChunks[0];
      return `Theo tài liệu chuẩn hóa về **${topChunk.section}** (${topChunk.documentTitle || topChunk.filename}):\n\n${topChunk.text}`;
    }

    return `Hệ thống Mekong Smart Irrigation đã ghi nhận câu hỏi của bạn. Để được giải thích chi tiết, bạn có thể chọn ô canh tác trên bản đồ hoặc hỏi cụ thể về độ ẩm tầng rễ (SWVL2), dự báo T+1/T+2/T+3, hoặc quy trình tưới ngập khô xen kẽ AWD.`;
  }

  async callGemini(promptText) {
    return new Promise((resolve, reject) => {
      const url = `https://generativelanguage.googleapis.com/v1beta/models/gemini-1.5-flash:generateContent?key=${this.geminiApiKey}`;
      const payload = JSON.stringify({
        contents: [{ parts: [{ text: promptText }] }],
        generationConfig: {
          temperature: 0.2,
          maxOutputTokens: 700
        }
      });

      const parsedUrl = new URL(url);
      const options = {
        hostname: parsedUrl.hostname,
        path: parsedUrl.pathname + parsedUrl.search,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload)
        },
        timeout: 10000
      };

      const req = https.request(options, (res) => {
        let body = '';
        res.on('data', chunk => body += chunk);
        res.on('end', () => {
          try {
            const data = JSON.parse(body);
            if (data.candidates && data.candidates[0] && data.candidates[0].content) {
              const text = data.candidates[0].content.parts[0].text;
              resolve(text);
            } else {
              reject(new Error('Invalid Gemini API response structure'));
            }
          } catch (e) {
            reject(e);
          }
        });
      });

      req.on('error', reject);
      req.on('timeout', () => {
        req.destroy();
        reject(new Error('Gemini API timeout after 10s'));
      });

      req.write(payload);
      req.end();
    });
  }
}

const instance = new LLMClient();
module.exports = instance;
