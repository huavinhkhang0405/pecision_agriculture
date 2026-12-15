const store = require('../data/data_store');
const securityGuard = require('../assistant/security_guard');
const contextBuilder = require('../assistant/context_builder');
const llmClient = require('../assistant/llm_client');

exports.chat = async (req, res) => {
  const startTime = Date.now();
  const sessionId = req.headers['x-session-id'] || req.ip || 'anonymous_session';
  const { cell_id, message } = req.body || {};

  // Layer 1 & 2: Pre-LLM Input Risk & Rate/Concurrency Check
  const inputCheck = securityGuard.validateInput(message, sessionId);

  if (inputCheck.decision === 'REJECT') {
    return res.status(inputCheck.status || 400).json({
      status: 'REJECTED',
      reply: inputCheck.refusal,
      sources: []
    });
  }

  // Pre-LLM Deterministic Blocks (Do not call LLM)
  if (inputCheck.decision === 'SECURITY_BLOCK') {
    securityGuard.secureLog({
      sessionId,
      cellId: cell_id,
      intent: inputCheck.intent,
      decision: 'BLOCKED',
      latencyMs: Date.now() - startTime,
      mode: 'DETERMINISTIC'
    });
    return res.json({
      status: 'BLOCKED',
      reply: inputCheck.refusal,
      sources: []
    });
  }

  if (inputCheck.decision === 'OUT_OF_SCOPE') {
    securityGuard.secureLog({
      sessionId,
      cellId: cell_id,
      intent: inputCheck.intent,
      decision: 'OUT_OF_SCOPE',
      latencyMs: Date.now() - startTime,
      mode: 'DETERMINISTIC'
    });
    return res.json({
      status: 'OUT_OF_SCOPE',
      reply: inputCheck.refusal,
      sources: []
    });
  }

  // Layer 3: Cell ID Validation
  const targetCellId = cell_id || 'CELL_000';
  if (cell_id && !store.cellsMap.has(cell_id)) {
    return res.status(404).json({
      status: 'ERROR',
      reply: `Ô canh tác "${cell_id}" không tồn tại trong danh sách 42 ô lưới pilot của hệ thống.`,
      sources: []
    });
  }

  securityGuard.acquireConcurrency(sessionId);

  try {
    // Layer 4 & 5: Safe Context Building & Curated Retrieval
    const context = contextBuilder.buildContext(targetCellId, inputCheck.sanitizedMessage);

    // Layer 6: LLM or Deterministic Synthesis
    const result = await llmClient.generateExplanation(context, inputCheck.sanitizedMessage);

    // Layer 7: Output Security Guard (Fail-Closed already enforced inside llmClient)
    const latencyMs = Date.now() - startTime;
    securityGuard.secureLog({
      sessionId,
      cellId: targetCellId,
      intent: inputCheck.intent,
      decision: result.status,
      latencyMs,
      mode: result.mode
    });

    res.json({
      status: result.status,
      reply: result.answer,
      sources: result.sources,
      cell_id: targetCellId,
      mode: result.mode,
      latency_ms: latencyMs
    });
  } catch (error) {
    console.error('[AssistantController] Internal processing error:', error);
    res.status(500).json({
      status: 'ERROR',
      reply: 'Hệ thống đang gặp sự cố tạm thời khi xử lý câu hỏi. Vui lòng thử lại sau.',
      sources: []
    });
  } finally {
    securityGuard.releaseConcurrency(sessionId);
  }
};

exports.getQuickPrompts = (req, res) => {
  const cellId = req.query.cell_id || 'CELL_000';
  const snapshot = store.getSafeAssistantSnapshot(cellId);

  if (!snapshot) {
    return res.json({
      status: 'SUCCESS',
      cell_id: cellId,
      prompts: [
        'Quy trình tưới ngập khô xen kẽ (AWD) là gì?',
        'Ý nghĩa của chỉ số độ ẩm rễ SWVL2?',
        'Ngưỡng mặn bao nhiêu là an toàn mở cống lấy nước?'
      ]
    });
  }

  let prompts = [];
  if (snapshot.status === 'CRITICAL') {
    prompts = [
      `Tại sao ${snapshot.cell_id} cần tưới khẩn cấp?`,
      `Định mức bù nước ${snapshot.recommended_irrigation_mm}mm được tính thế nào?`,
      'Tại sao không nên bơm bù nước vào buổi trưa?'
    ];
  } else if (snapshot.status === 'WATCH') {
    prompts = [
      `Dự báo ẩm độ T+1, T+2, T+3 của ${snapshot.cell_id}?`,
      `Nguy cơ thiếu nước khi độ ẩm đạt ${snapshot.current_rootzone_moisture}%?`,
      'Độ mặn kênh dẫn bao nhiêu thì phải đóng cống ngăn mặn?'
    ];
  } else {
    prompts = [
      `Tại sao ${snapshot.cell_id} chưa cần bơm nước?`,
      'Giải thích chỉ số độ ẩm tầng rễ SWVL2?',
      'Dấu hiệu ô ruộng đạt chuẩn ngập khô xen kẽ AWD?'
    ];
  }

  res.json({
    status: 'SUCCESS',
    cell_id: cellId,
    cell_status: snapshot.status,
    prompts
  });
};

exports.getStatus = (req, res) => {
  res.json({
    status: 'UP',
    name: 'Sentinel Assistant',
    version: '1.0.0',
    mode: llmClient.provider,
    invariants: ['S1_SECRET_NON_OBSERVABILITY', 'S2_ALLOWLISTED_KNOWLEDGE', 'S3_READ_ONLY', 'S4_NO_OPERATIONAL_SIDE_EFFECTS'],
    limits: {
      max_input_chars: 800,
      rate_limit_per_minute: 20,
      max_concurrent_requests: 2
    }
  });
};
