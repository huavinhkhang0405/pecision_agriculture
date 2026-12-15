const store = require('../data/data_store');

exports.stream = (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no',
    'Access-Control-Allow-Origin': '*'
  });

  res.write('retry: 5000\n\n');

  // Replay semantics for Last-Event-ID (Phase 6 Handshake)
  const lastEventId = req.headers['last-event-id'];
  if (lastEventId) {
    const lastSeq = parseInt(lastEventId, 10);
    if (!isNaN(lastSeq)) {
      const missed = store.outbox.filter(item => item.notification_id > lastSeq);
      missed.forEach(item => {
        const payload = {
          notification_id: item.notification_id,
          event_type: item.event_type,
          data: item.payload,
          is_replay: true
        };
        res.write(`event: prediction-update\nid: ${item.notification_id}\ndata: ${JSON.stringify(payload)}\n\n`);
      });
    }
  }

  // Register client
  store.listeners.add(res);
  store.pipelineStats.activeSseConnections = store.listeners.size;

  // Send initial connection packet
  res.write(`event: connection-ack\ndata: ${JSON.stringify({
    message: 'Connected to Mekong Smart Irrigation Real-time Event Stream',
    active_listeners: store.listeners.size,
    timestamp: new Date().toISOString()
  })}\n\n`);

  // Heartbeat ping every 15s
  const pingInterval = setInterval(() => {
    res.write(`event: ping\ndata: ${JSON.stringify({ timestamp: new Date().toISOString() })}\n\n`);
  }, 15000);

  req.on('close', () => {
    clearInterval(pingInterval);
    store.listeners.delete(res);
    store.pipelineStats.activeSseConnections = store.listeners.size;
  });
};