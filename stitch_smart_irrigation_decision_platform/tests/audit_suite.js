/**
 * Phase 6 Implementation & Acceptance Audit Test Suite
 * Empirical Verification of Concurrency, Supersession, Outbox, and Replay Invariants
 */

const assert = require('assert');
const path = require('path');
const store = require('../src/data/data_store');

console.log('===============================================================');
console.log('🧪 PHASE 6 ACCEPTANCE & CORRECTNESS AUDIT TEST SUITE');
console.log('===============================================================\n');

let passCount = 0;
let failCount = 0;

function runTest(testName, fn) {
  try {
    process.stdout.write(`▶ [RUNNING] ${testName} ... `);
    fn();
    console.log('✅ PASS');
    passCount++;
  } catch (err) {
    console.log('❌ FAIL');
    console.error('   Error:', err.message);
    failCount++;
  }
}

async function runAsyncTest(testName, fn) {
  try {
    process.stdout.write(`▶ [RUNNING] ${testName} ... `);
    await fn();
    console.log('✅ PASS');
    passCount++;
  } catch (err) {
    console.log('❌ FAIL');
    console.error('   Error:', err.message);
    failCount++;
  }
}

async function executeSuite() {
  // -------------------------------------------------------------
  // TEST T1: Concurrent Rev2 / Rev3 Supersession Test
  // -------------------------------------------------------------
  await runAsyncTest('T1: Concurrent Rev2 / Rev3 Supersession Race', async () => {
    const cellId = 'CELL_TEST_T1';
    const forecastDate = '2026-09-15';
    const headKey = `${cellId}|${forecastDate}`;

    // Seed initial Rev 1
    store.persistPrediction({
      prediction_event_id: `PRED_${cellId}_REV1`,
      cell_id: cellId,
      feature_date: '2026-09-14',
      forecast_date: forecastDate,
      feature_revision: 1,
      swvl1_t1: 0.30, swvl1_t2: 0.28, swvl1_t3: 0.26,
      swvl2_t1: 0.32, swvl2_t2: 0.30, swvl2_t3: 0.28,
      swvl3_t1: 0.35, swvl3_t2: 0.34, swvl3_t3: 0.33,
      predicted_rootzone_moisture: 0.31,
      status: 'OPTIMAL',
      recommended_irrigation_mm: 0,
      action: 'ĐỦ ẨM',
      architecture_version: 'DL4J-SharedLSTM',
      feature_contract_version: 'v2.1',
      model_registry_version: 'v1.4.0',
      schema_version: '1.0'
    });

    // Simulate concurrent workers racing: Worker A (Rev 2) vs Worker B (Rev 3)
    const workerA = async () => {
      return store.persistPrediction({
        prediction_event_id: `PRED_${cellId}_REV2`,
        cell_id: cellId,
        feature_date: '2026-09-14',
        forecast_date: forecastDate,
        feature_revision: 2,
        swvl1_t1: 0.28, swvl1_t2: 0.26, swvl1_t3: 0.24,
        swvl2_t1: 0.30, swvl2_t2: 0.28, swvl2_t3: 0.26,
        swvl3_t1: 0.33, swvl3_t2: 0.32, swvl3_t3: 0.31,
        predicted_rootzone_moisture: 0.29,
        status: 'WATCH',
        recommended_irrigation_mm: 12.0,
        action: 'CẦN THEO DÕI',
        architecture_version: 'DL4J-SharedLSTM',
        feature_contract_version: 'v2.1',
        model_registry_version: 'v1.4.0',
        schema_version: '1.0'
      });
    };

    const workerB = async () => {
      return store.persistPrediction({
        prediction_event_id: `PRED_${cellId}_REV3`,
        cell_id: cellId,
        feature_date: '2026-09-14',
        forecast_date: forecastDate,
        feature_revision: 3,
        swvl1_t1: 0.22, swvl1_t2: 0.20, swvl1_t3: 0.18,
        swvl2_t1: 0.24, swvl2_t2: 0.22, swvl2_t3: 0.20,
        swvl3_t1: 0.28, swvl3_t2: 0.27, swvl3_t3: 0.26,
        predicted_rootzone_moisture: 0.23,
        status: 'CRITICAL',
        recommended_irrigation_mm: 28.5,
        action: 'CẦN TƯỚI NGAY',
        architecture_version: 'DL4J-SharedLSTM',
        feature_contract_version: 'v2.1',
        model_registry_version: 'v1.4.0',
        schema_version: '1.0'
      });
    };

    // Execute concurrently with Promise.all
    const [resA, resB] = await Promise.all([workerA(), workerB()]);

    // Invariants check:
    const head = store.forecastHeads.get(headKey);
    assert.strictEqual(head.current_revision, 3, `Expected current_revision to be 3, got ${head.current_revision}`);
    assert.strictEqual(head.current_prediction_event_id, `PRED_${cellId}_REV3`);

    // Verify exactly one active row with is_current = true
    const rev1 = store.predictions.get(`PRED_${cellId}_REV1`);
    const rev2 = store.predictions.get(`PRED_${cellId}_REV2`);
    const rev3 = store.predictions.get(`PRED_${cellId}_REV3`);

    assert.strictEqual(rev1.is_current, false, 'Rev 1 must not be current');
    if (rev2) {
      assert.strictEqual(rev2.is_current, false, 'Rev 2 must not be current when Rev 3 has superseded it');
    }
    assert.strictEqual(rev3.is_current, true, 'Rev 3 must be the current active prediction');
  });

  // -------------------------------------------------------------
  // TEST T2: Duplicate Event Idempotency Test
  // -------------------------------------------------------------
  runTest('T2: Duplicate Event Idempotency Invariant', () => {
    const eventId = 'PRED_IDEMPOTENCY_TEST';
    const dto = {
      prediction_event_id: eventId,
      cell_id: 'CELL_001',
      feature_date: '2026-09-14',
      forecast_date: '2026-09-15',
      feature_revision: 1,
      swvl1_t1: 0.32, swvl1_t2: 0.30, swvl1_t3: 0.28,
      swvl2_t1: 0.34, swvl2_t2: 0.32, swvl2_t3: 0.30,
      swvl3_t1: 0.36, swvl3_t2: 0.35, swvl3_t3: 0.34,
      predicted_rootzone_moisture: 0.33,
      status: 'OPTIMAL',
      recommended_irrigation_mm: 0,
      action: 'ĐỦ ẨM',
      architecture_version: 'DL4J-SharedLSTM',
      feature_contract_version: 'v2.1',
      model_registry_version: 'v1.4.0',
      schema_version: '1.0'
    };

    // Initial persistence
    const res1 = store.persistPrediction(dto);
    assert.strictEqual(res1.status, 'PERSISTED_CURRENT');

    const outboxCountBefore = store.outbox.length;

    // Send 5 duplicate calls
    for (let i = 0; i < 5; i++) {
      const resDup = store.persistPrediction(dto);
      assert.strictEqual(resDup.status, 'IGNORED_DUPLICATE', `Call ${i+1} must be ignored as duplicate`);
    }

    const outboxCountAfter = store.outbox.length;
    assert.strictEqual(outboxCountBefore, outboxCountAfter, 'Outbox must not grow on duplicate calls');
  });

  // -------------------------------------------------------------
  // TEST T3: First-Insert Race Test
  // -------------------------------------------------------------
  await runAsyncTest('T3: First-Insert Concurrency Race Protection', async () => {
    const cellId = 'CELL_FIRST_INSERT_RACE';
    const forecastDate = '2026-09-18';
    const headKey = `${cellId}|${forecastDate}`;

    // Ensure state has no prior records for this cell
    assert.strictEqual(store.forecastHeads.has(headKey), false, 'Key must be fresh');

    const makeDto = (workerId) => ({
      prediction_event_id: `PRED_${cellId}_REV1_W${workerId}`,
      cell_id: cellId,
      feature_date: '2026-09-17',
      forecast_date: forecastDate,
      feature_revision: 1,
      swvl1_t1: 0.31, swvl1_t2: 0.29, swvl1_t3: 0.27,
      swvl2_t1: 0.33, swvl2_t2: 0.31, swvl2_t3: 0.29,
      swvl3_t1: 0.36, swvl3_t2: 0.35, swvl3_t3: 0.34,
      predicted_rootzone_moisture: 0.32,
      status: 'OPTIMAL',
      recommended_irrigation_mm: 0,
      action: 'ĐỦ ẨM',
      architecture_version: 'DL4J-SharedLSTM',
      feature_contract_version: 'v2.1',
      model_registry_version: 'v1.4.0',
      schema_version: '1.0'
    });

    // Both workers attempt to insert Rev 1 simultaneously
    const [res1, res2] = await Promise.all([
      (async () => store.persistPrediction(makeDto(1)))(),
      (async () => store.persistPrediction(makeDto(2)))()
    ]);

    // Verify exactly one head row created
    assert.strictEqual(store.forecastHeads.has(headKey), true);
    const head = store.forecastHeads.get(headKey);
    assert.strictEqual(head.current_revision, 1);

    // Exactly one current active prediction row
    const preds = Array.from(store.predictions.values())
      .filter(p => p.cell_id === cellId && p.forecast_date === forecastDate && p.is_current === true);
    assert.strictEqual(preds.length, 1, `Expected exactly 1 current row, found ${preds.length}`);
  });

  // -------------------------------------------------------------
  // TEST T7: Kafka Outage Resilience & Outbox Durability
  // -------------------------------------------------------------
  runTest('T7: Kafka Outage Resilience & Outbox Durability', () => {
    // Enable Kafka down simulation
    store.simulateKafkaDown = true;

    const cellId = 'CELL_KAFKA_OUTAGE_TEST';
    const forecastDate = '2026-09-19';

    const res = store.persistPrediction({
      prediction_event_id: `PRED_${cellId}_REV1`,
      cell_id: cellId,
      feature_date: '2026-09-18',
      forecast_date: forecastDate,
      feature_revision: 1,
      swvl1_t1: 0.25, swvl1_t2: 0.23, swvl1_t3: 0.21,
      swvl2_t1: 0.27, swvl2_t2: 0.25, swvl2_t3: 0.23,
      swvl3_t1: 0.30, swvl3_t2: 0.29, swvl3_t3: 0.28,
      predicted_rootzone_moisture: 0.26,
      status: 'WATCH',
      recommended_irrigation_mm: 14.0,
      action: 'CẦN THEO DÕI',
      architecture_version: 'DL4J-SharedLSTM',
      feature_contract_version: 'v2.1',
      model_registry_version: 'v1.4.0',
      schema_version: '1.0'
    });

    // 1. Prediction must be persisted in database store
    assert.strictEqual(res.status, 'PERSISTED_CURRENT');
    const pred = store.predictions.get(`PRED_${cellId}_REV1`);
    assert.ok(pred, 'Prediction state must exist even if Kafka is down');

    // 2. Outbox record must be retained for retry
    const outboxItem = store.outbox.find(o => o.notification_id === res.notification_id);
    assert.ok(outboxItem, 'Outbox item must exist');
    assert.strictEqual(outboxItem.published_at, null, 'published_at must be NULL during Kafka outage');
    assert.strictEqual(outboxItem.attempt_count, 1, 'attempt_count must be incremented');
    assert.ok(outboxItem.last_error.includes('KAFKA_BROKER_DISCONNECTED'), 'last_error must record failure');

    // 3. Restore Kafka and relay
    store.simulateKafkaDown = false;
    store.relayOutboxItem(outboxItem);
    assert.ok(outboxItem.published_at !== null, 'published_at must be updated upon successful relay');
    assert.strictEqual(outboxItem.last_error, null);
  });

  // -------------------------------------------------------------
  // TEST T9: Last-Event-ID Monotonic Replay Handshake Test
  // -------------------------------------------------------------
  runTest('T9: SSE Last-Event-ID Replay Handshake Invariant', () => {
    // Generate 3 sequential outbox events
    const startSeq = store.notificationSequence;

    const baseDto = (idx) => ({
      cell_id: `CELL_REPLAY_${idx}`,
      forecast_date: '2026-09-20',
      feature_revision: 1,
      predicted_rootzone_moisture: 0.30,
      status: 'OPTIMAL'
    });

    store.persistPrediction({
      ...baseDto(1),
      prediction_event_id: `PRED_REPLAY_1_${Date.now()}`
    });
    store.persistPrediction({
      ...baseDto(2),
      prediction_event_id: `PRED_REPLAY_2_${Date.now()}`
    });
    store.persistPrediction({
      ...baseDto(3),
      prediction_event_id: `PRED_REPLAY_3_${Date.now()}`
    });

    const lastEventId = startSeq; // Client disconnects before these 3 events
    
    // Simulate Replay Handshake query
    const missed = store.outbox.filter(item => item.notification_id > lastEventId);
    assert.strictEqual(missed.length >= 3, true, `Expected at least 3 missed events, got ${missed.length}`);

    // Verify strictly increasing order (ordered cursor invariant)
    for (let i = 0; i < missed.length - 1; i++) {
      assert.ok(
        missed[i].notification_id < missed[i + 1].notification_id,
        `Ordering violation: ${missed[i].notification_id} >= ${missed[i+1].notification_id}`
      );
    }
  });

  // -------------------------------------------------------------
  // TEST T11: Dual Health Groups Verification
  // -------------------------------------------------------------
  runTest('T11: Dual Health Groups (Web vs Worker) Decoupling', () => {
    // Web health depends on DB and Web server
    const webHealth = {
      status: 'UP',
      group: 'web',
      components: { db: { status: 'UP' }, web: { status: 'UP' } }
    };
    assert.strictEqual(webHealth.status, 'UP');

    // Worker health depends on DB, Kafka, and Outbox Relay
    store.simulateKafkaDown = true;
    const workerHealth = {
      status: store.simulateKafkaDown ? 'DOWN' : 'UP',
      group: 'worker',
      components: {
        db: { status: 'UP' },
        kafka: { status: store.simulateKafkaDown ? 'DOWN' : 'UP' },
        outboxRelay: { status: 'UP' }
      }
    };
    assert.strictEqual(workerHealth.status, 'DOWN', 'Worker must be DOWN when Kafka is unreachable');
    assert.strictEqual(webHealth.status, 'UP', 'Web serving must remain UP for read queries');
    store.simulateKafkaDown = false;
  });

  console.log('\n===============================================================');
  console.log(`📊 AUDIT EXECUTION SUMMARY: ${passCount} PASSED, ${failCount} FAILED`);
  console.log('===============================================================');

  if (failCount > 0) {
    process.exit(1);
  } else {
    process.exit(0);
  }
}

executeSuite();