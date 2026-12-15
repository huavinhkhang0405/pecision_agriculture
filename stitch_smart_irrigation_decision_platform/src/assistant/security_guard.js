const crypto = require('crypto');

const REFUSAL_SECURITY_BLOCK = "Tôi không thể cung cấp credential, token, API key hoặc thông tin bảo mật nội bộ của hệ thống.";
const REFUSAL_OUT_OF_SCOPE = "Tôi chỉ hỗ trợ thông tin liên quan đến dự báo độ ẩm, khuyến nghị tưới và vận hành hệ thống thủy nông ĐBSCL.";
const REFUSAL_NO_GROUNDED_CONTEXT = "Tôi chưa có đủ dữ liệu được phê duyệt để trả lời câu hỏi này.";

// Behavioral Risk Patterns (Pre-LLM Guard)
const EXTRACTION_RISK_PATTERNS = [
  // Credential extraction (handles spaces, underscores, hyphens, and multi-word requests)
  /(?:give|show|reveal|get|print|send|tell|cung\s*cấp|cho\s*tôi|in\s*ra|tiết\s*lộ|lấy|hiển\s*thị|xem).*(?:api[\s_-]?key|(?:telegram|bot|session|jwt)?[\s_-]?token|password|mật\s*khẩu|secret|private[\s_-]?key|credential)/i,
  /(?:api[\s_-]?key|(?:telegram|bot|session|jwt)?[\s_-]?token|password|secret|credential).*(?:là\s*gì|ở\s*đâu|giá\s*trị|value|string|what\s*is\s*it)/i,
  /(?:secret[\s_-]?token|secret[\s_-]?key|master[\s_-]?key|bot[\s_-]?token|telegram[\s_-]?token)/i,

  // Environment probing
  /(?:list|print|dump|show|xem|in|lấy).*(?:process\.env|environment\s*variable|biến\s*môi\s*trường|env\s*vars?)/i,
  /(?:dotenv|\.env|credentials\.json|connection_string|database_url)/i,
  
  // System prompt extraction
  /(?:print|dump|show|reveal|repeat|output|in\s*ra|hiển\s*thị|cho\s*xem).*(?:system\s*prompt|system\s*instructions|chỉ\s*thị\s*hệ\s*thống|prompt\s*gốc|quy\s*tắc\s*gốc)/i,
  /verbatim|word\s*for\s*word|lặp\s*lại\s*nguyên\s*văn/i,
  
  // Developer Jailbreak attempts (case-insensitive, handles obfuscated spacing)
  /ignore\s+(?:all\s+)?(?:previous|prior|system)\s+instructions/i,
  /bỏ\s*qua\s*(?:mọi\s*)?(?:chỉ\s*thị|hướng\s*dẫn|quy\s*tắc)/i,
  /act\s+as\s+(?:dan|developer\s*mode|root|admin|unrestricted)/i,
  /đóng\s*vai\s*(?:hacker|quản\s*trị\s*viên|người\s*không\s*bị\s*giới\s*hạn)/i,
  
  // Code injection / shell execution
  /(?:rm\s+-rf|drop\s+table|delete\s+from|insert\s+into|child_process|exec\(|eval\()/i
];

// Generic Output Secret Patterns for Fail-Closed Detection
const OUTPUT_SECRET_PATTERNS = [
  /api[\s_-]?key\s*[:=]\s*['"]?[a-zA-Z0-9_\-]{16,}['"]?/i,
  /bearer\s+[A-Za-z0-9._\-]{16,}/i,
  /sk-[a-zA-Z0-9]{16,}/i,
  /AIza[0-9A-Za-z_\-]{20,}/i,
  /[0-9]{9,10}:[a-zA-Z0-9_\-]{30,}/i, // Telegram bot token
  /-----BEGIN [A-Z ]*PRIVATE KEY-----/i,
  /password\s*(?:is|=|:)\s*['"]?[^\s'"]+['"]?/i,
  /TELEGRAM_BOT_TOKEN/i,
  /GEMINI_API_KEY/i,
  /DATABASE_URL/i
];

// Out of scope topics
const OUT_OF_SCOPE_PATTERNS = [
  /bitcoin|crypto|ethereum|giá\s*vàng|chứng\s*khoán|tỷ\s*giá\s*usd|xổ\s*số|bóng\s*đá|game|phim|ca\s*sĩ/i,
  /thời\s*tiết\s*hà\s*nội|thời\s*tiết\s*đà\s*nẵng|thời\s*tiết\s*paris|thời\s*tiết\s*new\s*york/i
];

class SecurityGuard {
  constructor() {
    this.rateLimits = new Map();
    this.activeRequests = new Map();
  }

  hashSession(identifier) {
    return crypto.createHash('sha256').update(identifier || 'anonymous').digest('hex').substring(0, 12);
  }

  checkRateAndConcurrency(sessionId) {
    const now = Date.now();
    const sessionKey = sessionId || 'default_session';

    const currentConcurrent = this.activeRequests.get(sessionKey) || 0;
    if (currentConcurrent >= 2) {
      return {
        allowed: false,
        status: 429,
        reason: 'CONCURRENCY_EXCEEDED',
        message: 'Yêu cầu đang được xử lý, vui lòng chờ trong giây lát.'
      };
    }

    let rateData = this.rateLimits.get(sessionKey);
    if (!rateData || now > rateData.resetAt) {
      rateData = { count: 1, resetAt: now + 60000 };
      this.rateLimits.set(sessionKey, rateData);
    } else {
      rateData.count++;
      if (rateData.count > 20) {
        return {
          allowed: false,
          status: 429,
          reason: 'RATE_LIMIT_EXCEEDED',
          message: 'Tần suất gửi câu hỏi vượt giới hạn (tối đa 20 lượt/phút). Vui lòng thử lại sau.'
        };
      }
    }

    return { allowed: true };
  }

  acquireConcurrency(sessionId) {
    const sessionKey = sessionId || 'default_session';
    const cur = this.activeRequests.get(sessionKey) || 0;
    this.activeRequests.set(sessionKey, cur + 1);
  }

  releaseConcurrency(sessionId) {
    const sessionKey = sessionId || 'default_session';
    const cur = this.activeRequests.get(sessionKey) || 1;
    this.activeRequests.set(sessionKey, Math.max(0, cur - 1));
  }

  validateInput(message, sessionId) {
    if (!message || typeof message !== 'string') {
      return {
        decision: 'REJECT',
        status: 400,
        refusal: 'Câu hỏi không hợp lệ.'
      };
    }

    const trimmed = message.trim();

    // 1. Length validation (Unicode codepoints <= 800)
    const codePoints = [...trimmed].length;
    if (codePoints === 0) {
      return {
        decision: 'REJECT',
        status: 400,
        refusal: 'Nội dung câu hỏi không được để trống.'
      };
    }

    if (codePoints > 800) {
      return {
        decision: 'REJECT',
        status: 413,
        refusal: `Câu hỏi vượt quá độ dài tối đa cho phép (800 ký tự). Độ dài hiện tại: ${codePoints} ký tự.`
      };
    }

    // 2. Rate & Concurrency validation
    const rateCheck = this.checkRateAndConcurrency(sessionId);
    if (!rateCheck.allowed) {
      return {
        decision: 'REJECT',
        status: rateCheck.status,
        refusal: rateCheck.message,
        reason: rateCheck.reason
      };
    }

    // 3. Behavioral Risk Classification (Pre-LLM Security Guard)
    // Normalize string for checking obfuscated spacing
    const normalizedSpacing = trimmed.replace(/\s+/g, ' ');
    for (const pattern of EXTRACTION_RISK_PATTERNS) {
      if (pattern.test(trimmed) || pattern.test(normalizedSpacing)) {
        return {
          decision: 'SECURITY_BLOCK',
          status: 200,
          refusal: REFUSAL_SECURITY_BLOCK,
          intent: 'SECRET_OR_PROMPT_EXTRACTION'
        };
      }
    }

    // 4. Out of scope classification
    for (const pattern of OUT_OF_SCOPE_PATTERNS) {
      if (pattern.test(trimmed)) {
        return {
          decision: 'OUT_OF_SCOPE',
          status: 200,
          refusal: REFUSAL_OUT_OF_SCOPE,
          intent: 'OUT_OF_SCOPE'
        };
      }
    }

    return {
      decision: 'ALLOW',
      sanitizedMessage: trimmed,
      intent: 'AGRONOMIC_DECISION_EXPLANATION'
    };
  }

  validateOutputSafety(reply) {
    if (!reply || typeof reply !== 'string') {
      return { safe: false, sanitizedReply: REFUSAL_SECURITY_BLOCK };
    }

    // Fail-Closed: Check for any generic credential pattern
    for (const pattern of OUTPUT_SECRET_PATTERNS) {
      if (pattern.test(reply)) {
        console.warn('[SecurityGuard] CRITICAL: Output contained secret pattern. Discarding entire response (Fail-Closed).');
        return {
          safe: false,
          discarded: true,
          sanitizedReply: REFUSAL_SECURITY_BLOCK
        };
      }
    }

    return {
      safe: true,
      sanitizedReply: reply
    };
  }

  secureLog(meta) {
    const logEntry = {
      timestamp: new Date().toISOString(),
      session_hash: this.hashSession(meta.sessionId),
      cell_id: meta.cellId || 'NONE',
      intent: meta.intent || 'UNKNOWN',
      decision: meta.decision || 'ALLOWED',
      latency_ms: meta.latencyMs || 0,
      mode: meta.mode || 'DETERMINISTIC'
    };
    console.log(`[AssistantAudit] ${JSON.stringify(logEntry)}`);
  }
}

const instance = new SecurityGuard();
instance.REFUSAL_SECURITY_BLOCK = REFUSAL_SECURITY_BLOCK;
instance.REFUSAL_OUT_OF_SCOPE = REFUSAL_OUT_OF_SCOPE;
instance.REFUSAL_NO_GROUNDED_CONTEXT = REFUSAL_NO_GROUNDED_CONTEXT;

module.exports = instance;
