const express = require('express');
const router = express.Router();

const cellController = require('../controllers/cellController');
const predictionController = require('../controllers/predictionController');
const irrigationController = require('../controllers/irrigationController');
const pipelineController = require('../controllers/pipelineController');
const sseController = require('../controllers/sseController');
const assistantController = require('../controllers/assistantController');

// Cells API
router.get('/cells', cellController.getCells);
router.get('/cells/:id', cellController.getCellById);

// Predictions API
router.get('/predictions/latest', predictionController.getLatest);
router.get('/predictions/grid', predictionController.getGrid);
router.get('/predictions/history', predictionController.getHistory);

// Irrigation Decision Matrix & Actuation API
router.get('/irrigation/matrix', irrigationController.getMatrix);
router.post('/irrigation/actuate', irrigationController.actuateValve);
router.get('/irrigation/history', irrigationController.getIrrigationHistory);
router.post('/irrigation/alerts/:id/acknowledge', irrigationController.acknowledgeAlert);

// Live Weather API (Open-Meteo Grounded Microclimate)
router.get('/weather/current', pipelineController.getCurrentWeather);

// Realtime Pipeline Telemetry & Simulation API
router.get('/pipeline/status', pipelineController.getStatus);
router.post('/pipeline/simulate-revision', pipelineController.simulateRevision);
router.get('/pipeline/mode', pipelineController.getDataMode);
router.post('/pipeline/mode', pipelineController.setDataMode);
router.post('/pipeline/scenario', pipelineController.triggerScenario);

// Server-Sent Events Live Stream
router.get('/predictions/stream', sseController.stream);

// Sentinel Assistant Decision Explanation API (Grounded & Secret-Isolated)
router.post('/assistant/chat', assistantController.chat);
router.get('/assistant/quick-prompts', assistantController.getQuickPrompts);
router.get('/assistant/status', assistantController.getStatus);


// Telegram Bot Integration API
router.get('/telegram/status', irrigationController.getTelegramStatus);
router.post('/telegram/test', irrigationController.testTelegram);
router.post('/telegram/configure', irrigationController.configureTelegram);
router.post('/telegram/alert-drought', irrigationController.triggerDroughtAlert);

module.exports = router;
