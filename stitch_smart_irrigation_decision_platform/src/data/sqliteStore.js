const fs = require('fs');
const path = require('path');

let DatabaseSync = null;
try {
  ({ DatabaseSync } = require('node:sqlite'));
} catch (err) {
  console.warn('[SQLiteStore] Built-in node:sqlite unavailable (requires Node.js >= 22.5):', err.message);
}

const DEFAULT_DB_DIR = path.join(__dirname, '..', '..', 'data');
const DEFAULT_DB_PATH = path.join(DEFAULT_DB_DIR, 'irrigation.db');

class SqliteStore {
  constructor(dbPath = DEFAULT_DB_PATH) {
    this.dbPath = dbPath;
    this.db = null;
    this.enabled = false;
    this.stmts = {};
    this.init();
  }

  init() {
    if (!DatabaseSync) return;
    try {
      const dir = path.dirname(this.dbPath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }

      this.db = new DatabaseSync(this.dbPath);
      this.db.exec('PRAGMA journal_mode = WAL;');
      this.db.exec('PRAGMA synchronous = NORMAL;');
      this.db.exec('PRAGMA foreign_keys = ON;');

      this.db.exec(`
        CREATE TABLE IF NOT EXISTS valve_states (
          cell_id TEXT PRIMARY KEY,
          state TEXT NOT NULL DEFAULT 'CLOSED',
          flow_rate_m3h REAL NOT NULL DEFAULT 0,
          delivered_mm REAL NOT NULL DEFAULT 0,
          target_dosage_mm REAL NOT NULL DEFAULT 0,
          initial_moisture REAL NOT NULL DEFAULT 0,
          duration_seconds INTEGER NOT NULL DEFAULT 0,
          remaining_seconds INTEGER NOT NULL DEFAULT 0,
          field_estimated_minutes INTEGER NOT NULL DEFAULT 0,
          opened_at TEXT,
          estimated_finish_at TEXT,
          closed_at TEXT,
          completed_at TEXT,
          last_action_at TEXT,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cell_moisture_state (
          cell_id TEXT PRIMARY KEY,
          swvl1 REAL NOT NULL,
          swvl2 REAL NOT NULL,
          swvl3 REAL NOT NULL,
          rootzone_moisture REAL NOT NULL,
          status TEXT NOT NULL,
          action TEXT,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS irrigation_history (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          cell_id TEXT NOT NULL,
          province TEXT,
          event_type TEXT NOT NULL,
          initial_moisture REAL,
          final_moisture REAL,
          target_dosage_mm REAL,
          delivered_mm REAL,
          duration_seconds INTEGER,
          operator TEXT DEFAULT 'SCADA_DISPATCHER',
          created_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_irrigation_history_cell_time
          ON irrigation_history (cell_id, created_at DESC);

        CREATE TABLE IF NOT EXISTS system_settings (
          key TEXT PRIMARY KEY,
          value TEXT,
          updated_at TEXT NOT NULL
        );
      `);

      this.prepareStatements();
      this.enabled = true;
      console.log(`[SQLiteStore] Connected to ${this.dbPath} (WAL mode)`);
    } catch (err) {
      console.error('[SQLiteStore] Initialization failed, falling back to in-memory only:', err.message);
      this.db = null;
      this.enabled = false;
    }
  }

  prepareStatements() {
    this.stmts.upsertValve = this.db.prepare(`
      INSERT INTO valve_states (
        cell_id, state, flow_rate_m3h, delivered_mm, target_dosage_mm,
        initial_moisture, duration_seconds, remaining_seconds, field_estimated_minutes,
        opened_at, estimated_finish_at, closed_at, completed_at, last_action_at, updated_at
      ) VALUES (
        ?, ?, ?, ?, ?,
        ?, ?, ?, ?,
        ?, ?, ?, ?, ?, ?
      )
      ON CONFLICT(cell_id) DO UPDATE SET
        state = excluded.state,
        flow_rate_m3h = excluded.flow_rate_m3h,
        delivered_mm = excluded.delivered_mm,
        target_dosage_mm = excluded.target_dosage_mm,
        initial_moisture = excluded.initial_moisture,
        duration_seconds = excluded.duration_seconds,
        remaining_seconds = excluded.remaining_seconds,
        field_estimated_minutes = excluded.field_estimated_minutes,
        opened_at = excluded.opened_at,
        estimated_finish_at = excluded.estimated_finish_at,
        closed_at = excluded.closed_at,
        completed_at = excluded.completed_at,
        last_action_at = excluded.last_action_at,
        updated_at = excluded.updated_at
    `);

    this.stmts.getAllValves = this.db.prepare('SELECT * FROM valve_states');

    this.stmts.upsertMoisture = this.db.prepare(`
      INSERT INTO cell_moisture_state (
        cell_id, swvl1, swvl2, swvl3, rootzone_moisture, status, action, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(cell_id) DO UPDATE SET
        swvl1 = excluded.swvl1,
        swvl2 = excluded.swvl2,
        swvl3 = excluded.swvl3,
        rootzone_moisture = excluded.rootzone_moisture,
        status = excluded.status,
        action = excluded.action,
        updated_at = excluded.updated_at
    `);

    this.stmts.getAllMoisture = this.db.prepare('SELECT * FROM cell_moisture_state');

    this.stmts.insertHistory = this.db.prepare(`
      INSERT INTO irrigation_history (
        cell_id, province, event_type, initial_moisture, final_moisture,
        target_dosage_mm, delivered_mm, duration_seconds, operator, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);

    this.stmts.getHistory = this.db.prepare(`
      SELECT * FROM irrigation_history
      ORDER BY id DESC
      LIMIT ?
    `);

    this.stmts.getHistoryByCell = this.db.prepare(`
      SELECT * FROM irrigation_history
      WHERE cell_id = ?
      ORDER BY id DESC
      LIMIT ?
    `);

    this.stmts.upsertSetting = this.db.prepare(`
      INSERT INTO system_settings (key, value, updated_at)
      VALUES (?, ?, ?)
      ON CONFLICT(key) DO UPDATE SET
        value = excluded.value,
        updated_at = excluded.updated_at
    `);

    this.stmts.getAllSettings = this.db.prepare('SELECT key, value FROM system_settings');
  }

  saveValveState(valve) {
    if (!this.enabled || !valve || !valve.cell_id) return;
    try {
      const now = new Date().toISOString();
      this.stmts.upsertValve.run(
        valve.cell_id,
        valve.state || 'CLOSED',
        Number(valve.flow_rate_m3h || 0),
        Number(valve.delivered_mm || 0),
        Number(valve.target_dosage_mm || 0),
        Number(valve.initial_moisture || 0),
        Math.round(Number(valve.duration_seconds || 0)),
        Math.round(Number(valve.remaining_seconds || 0)),
        Math.round(Number(valve.field_estimated_minutes || 0)),
        valve.opened_at || null,
        valve.estimated_finish_at || null,
        valve.closed_at || null,
        valve.completed_at || null,
        valve.last_action_at || now,
        now
      );
    } catch (err) {
      console.error('[SQLiteStore] saveValveState error:', err.message);
    }
  }

  loadAllValveStates() {
    if (!this.enabled) return [];
    try {
      return this.stmts.getAllValves.all();
    } catch (err) {
      console.error('[SQLiteStore] loadAllValveStates error:', err.message);
      return [];
    }
  }

  saveMoistureState(cellId, swvl1, swvl2, swvl3, rootzone, status, action) {
    if (!this.enabled || !cellId) return;
    try {
      this.stmts.upsertMoisture.run(
        cellId,
        Number(swvl1),
        Number(swvl2),
        Number(swvl3),
        Number(rootzone),
        status || 'OPTIMAL',
        action || '',
        new Date().toISOString()
      );
    } catch (err) {
      console.error('[SQLiteStore] saveMoistureState error:', err.message);
    }
  }

  loadAllMoistureStates() {
    if (!this.enabled) return [];
    try {
      return this.stmts.getAllMoisture.all();
    } catch (err) {
      console.error('[SQLiteStore] loadAllMoistureStates error:', err.message);
      return [];
    }
  }

  recordIrrigationEvent(evt) {
    if (!this.enabled || !evt || !evt.cell_id) return;
    try {
      this.stmts.insertHistory.run(
        evt.cell_id,
        evt.province || null,
        evt.event_type || 'UNKNOWN',
        evt.initial_moisture != null ? Number(evt.initial_moisture) : null,
        evt.final_moisture != null ? Number(evt.final_moisture) : null,
        evt.target_dosage_mm != null ? Number(evt.target_dosage_mm) : null,
        evt.delivered_mm != null ? Number(evt.delivered_mm) : null,
        evt.duration_seconds != null ? Math.round(Number(evt.duration_seconds)) : null,
        evt.operator || 'SCADA_DISPATCHER',
        evt.created_at || new Date().toISOString()
      );
    } catch (err) {
      console.error('[SQLiteStore] recordIrrigationEvent error:', err.message);
    }
  }

  getIrrigationHistory(limit = 50, cellId = null) {
    if (!this.enabled) return [];
    try {
      const safeLimit = Math.max(1, Math.min(500, Number(limit) || 50));
      if (cellId) {
        return this.stmts.getHistoryByCell.all(cellId, safeLimit);
      }
      return this.stmts.getHistory.all(safeLimit);
    } catch (err) {
      console.error('[SQLiteStore] getIrrigationHistory error:', err.message);
      return [];
    }
  }

  saveSetting(key, value) {
    if (!this.enabled || !key) return;
    try {
      this.stmts.upsertSetting.run(key, String(value ?? ''), new Date().toISOString());
    } catch (err) {
      console.error('[SQLiteStore] saveSetting error:', err.message);
    }
  }

  loadSettings() {
    if (!this.enabled) return {};
    try {
      const rows = this.stmts.getAllSettings.all();
      const out = {};
      for (const r of rows) out[r.key] = r.value;
      return out;
    } catch (err) {
      console.error('[SQLiteStore] loadSettings error:', err.message);
      return {};
    }
  }

  close() {
    if (this.db) {
      try {
        this.db.close();
      } catch (_) {}
      this.db = null;
      this.enabled = false;
    }
  }
}

module.exports = new SqliteStore();
module.exports.SqliteStore = SqliteStore;
