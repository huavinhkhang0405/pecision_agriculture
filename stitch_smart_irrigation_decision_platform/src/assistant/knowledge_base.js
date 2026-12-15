
function removeAccents(str) {
  if (!str) return '';
  return str.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/Đ/g, 'D');
}

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const INGESTION_SECRET_PATTERNS = [
  /api[_-]?key\s*[:=]\s*['"][a-zA-Z0-9_\-]{16,}['"]/i,
  /token\s*[:=]\s*['"][a-zA-Z0-9_\-]{16,}['"]/i,
  /bearer\s+[A-Za-z0-9._\-]{20,}/i,
  /sk-[a-zA-Z0-9]{20,}/i,
  /AIza[0-9A-Za-z\-_]{35}/i,
  /[0-9]{9,10}:[a-zA-Z0-9_\-]{35}/i,
  /-----BEGIN [A-Z ]*PRIVATE KEY-----/i,
  /password\s*[:=]\s*['"][^'"]+['"]/i
];

const STOP_WORDS = new Set([
  'tại', 'sao', 'cho', 'tôi', 'biết', 'là', 'gì', 'như', 'thế', 'nào', 
  'với', 'và', 'các', 'của', 'được', 'này', 'hãy', 'giải', 'thích',
  'làm', 'để', 'nên', 'khi', 'có', 'trong', 'what', 'is', 'why', 'how', 'the', 'and', 'for', 'about'
]);

class KnowledgeBase {
  constructor(configPath) {
    this.baseDir = path.resolve(__dirname, '../../');
    this.configPath = configPath || path.join(this.baseDir, 'configs/assistant_config.json');
    this.config = JSON.parse(fs.readFileSync(this.configPath, 'utf8'));
    this.allowedSources = this.config.assistant.retrieval.knowledge_sources;
    this.chunks = [];
    this.documents = new Map();
    this.initialized = false;
    
    this.loadAllDocuments();
  }

  scanForSecrets(text, filename) {
    for (const pattern of INGESTION_SECRET_PATTERNS) {
      if (pattern.test(text)) {
        throw new Error(`INGESTION_REJECTED: Sensitive credential pattern detected in ${filename}`);
      }
    }
  }

  loadAllDocuments() {
    this.chunks = [];
    this.documents.clear();

    for (const [docId, meta] of Object.entries(this.allowedSources)) {
      const fullPath = path.join(this.baseDir, meta.path);
      
      if (!fullPath.startsWith(path.join(this.baseDir, 'src/assistant/knowledge'))) {
        throw new Error(`SECURITY_DENIED: Path ${meta.path} is outside allowed knowledge directory`);
      }

      if (!fs.existsSync(fullPath)) {
        throw new Error(`MISSING_DOCUMENT: Allowed knowledge file not found: ${meta.filename}`);
      }

      const rawContent = fs.readFileSync(fullPath, 'utf8');

      // 1. Ingestion Secret Scanning
      this.scanForSecrets(rawContent, meta.filename);

      // 2. Hash Integrity Verification
      const calculatedHash = crypto.createHash('sha256').update(rawContent).digest('hex');
      if (meta.sha256 && meta.sha256 !== calculatedHash) {
        console.warn(`[KnowledgeBase] WARNING: Hash mismatch for ${meta.filename}. Expected: ${meta.sha256.substring(0, 8)}, Got: ${calculatedHash.substring(0, 8)}`);
      }

      this.documents.set(docId, {
        docId,
        filename: meta.filename,
        content: rawContent,
        hash: calculatedHash
      });

      // 3. Chunking
      this.chunkDocument(docId, meta.filename, rawContent);
    }

    this.initialized = true;
    console.log(`[KnowledgeBase] Initialized with ${this.documents.size} verified documents, ${this.chunks.length} chunks.`);
  }

  chunkDocument(docId, filename, content) {
    const lines = content.split('\n');
    let docMainTitle = filename;
    let currentTitle = filename;
    let currentLines = [];

    for (const line of lines) {
      if (line.startsWith('# ')) {
        docMainTitle = line.replace(/^#\s*/, '').trim();
        currentTitle = docMainTitle;
      } else if (line.startsWith('## ')) {
        const textContent = currentLines.join('\n').trim();
        if (textContent.length > 0) {
          this.chunks.push({
            docId,
            filename,
            documentTitle: docMainTitle,
            section: currentTitle,
            text: textContent
          });
          currentLines = [];
        }
        currentTitle = line.replace(/^##\s*/, '').trim();
      } else {
        currentLines.push(line);
      }
    }

    const textContent = currentLines.join('\n').trim();
    if (textContent.length > 0) {
      this.chunks.push({
        docId,
        filename,
        documentTitle: docMainTitle,
        section: currentTitle,
        text: textContent
      });
    }
  }

  tokenize(text) {
    const rawTokens = text.toLowerCase()
      .replace(/[.,/#!$%^&*;:{}=\-_`~()?]/g, ' ')
      .split(/\s+/)
      .filter(w => w.length >= 2 && !STOP_WORDS.has(w) && !/^cell_\d+$/i.test(w));
    
    // Include both original and accent-folded tokens for robust matching
    const tokens = new Set();
    for (const t of rawTokens) {
      tokens.add(t);
      const folded = removeAccents(t);
      if (folded.length >= 2) tokens.add(folded);
    }
    return Array.from(tokens);
  }

  search(query, topK = 3, minScore = 0.12) {
    if (!this.initialized) {
      this.loadAllDocuments();
    }

    const queryTokens = this.tokenize(query);
    if (queryTokens.length === 0) return [];

    const scored = this.chunks.map(chunk => {
      const chunkTokens = this.tokenize(chunk.section + ' ' + chunk.text);
      let matchCount = 0;
      let exactBonus = 0;

      for (const qToken of queryTokens) {
        if (chunkTokens.includes(qToken)) {
          matchCount++;
          if (['swvl1', 'swvl2', 'swvl3', 'awd', 'tưới', 'ẩm', 'độ ẩm', 'lstm', 'penman', 'et0', 'era5', 't+1', 't+2', 't+3', 'critical', 'watch', 'optimal', 'mặn', 'cống', 'nước'].includes(qToken)) {
            exactBonus += 2.0;
          }
        }
      }

      if (chunk.text.toLowerCase().includes(query.toLowerCase())) {
        exactBonus += 3.0;
      }

      const score = (matchCount + exactBonus) / (Math.sqrt(chunkTokens.length) + 1);
      return { ...chunk, score };
    });

    scored.sort((a, b) => b.score - a.score);
    const results = scored.slice(0, topK).filter(c => c.score >= minScore);

    return results;
  }
}

const instance = new KnowledgeBase();
module.exports = instance;
