// Express server that connects to MQTT broker and relays messages via WebSocket
import express from 'express';
import cors from 'cors';
import { WebSocketServer } from 'ws';
import mqtt from 'mqtt';
import { createServer } from 'http';

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server, clientTracking: true });
const port = process.env.PORT || 3000;

// MQTT client setup with options
const mqttOptions = {
  keepalive: 60,
  reconnectPeriod: 5000,
  clean: true,
  connectTimeout: 4000
};

// MQTT client setup - connect to local Mosquitto broker
const mqttClient = mqtt.connect('mqtt://localhost:1883', mqttOptions);

// MQTT topics
const TOPIC_SENSOR = 'pharmachain/sensor/#';
const TOPIC_LEDGER = 'pharmachain/ledger/#';

// Store connected WebSocket clients
const clients = new Set();

// Handle MQTT errors
mqttClient.on('error', (err) => {
  console.error('MQTT error:', err);
});

mqttClient.on('offline', () => {
  console.log('MQTT client offline');
});

mqttClient.on('reconnect', () => {
  console.log('MQTT client reconnecting...');
});

// Handle MQTT connection
mqttClient.on('connect', () => {
  console.log('Connected to MQTT broker');
  mqttClient.subscribe([TOPIC_SENSOR, TOPIC_LEDGER], (err) => {
    if (err) console.error('MQTT subscription error:', err);
    else console.log('Subscribed to topics:', TOPIC_SENSOR, TOPIC_LEDGER);
  });
});

// Relay MQTT messages to all WebSocket clients
mqttClient.on('message', (topic, message) => {
  try {
    const messageStr = message.toString();
    const data = JSON.parse(messageStr);
    const payload = { topic, data };
    
    // Broadcast to all connected WebSocket clients
    const deadClients = new Set();
    clients.forEach(client => {
      if (client.readyState === 1) { // OPEN
        try {
          client.send(JSON.stringify(payload));
        } catch (err) {
          console.error('Error sending to WebSocket client:', err);
          deadClients.add(client);
        }
      } else {
        deadClients.add(client);
      }
    });

    // Cleanup dead clients
    deadClients.forEach(client => {
      try {
        client.terminate();
        clients.delete(client);
      } catch (err) {
        console.error('Error cleaning up dead client:', err);
      }
    });
  } catch (err) {
    console.error('Error processing MQTT message:', err, 'Message:', message.toString());
  }
});

// WebSocket connection handler
wss.on('connection', (ws, req) => {
  console.log('WebSocket client connected from:', req.socket.remoteAddress);
  clients.add(ws);

  // Setup ping-pong to detect stale connections
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('error', (error) => {
    console.error('WebSocket client error:', error);
    try {
      ws.terminate();
    } catch (err) {
      console.error('Error terminating WebSocket:', err);
    }
    clients.delete(ws);
  });

  ws.on('close', () => {
    console.log('WebSocket client disconnected');
    clients.delete(ws);
  });
});

// Check for stale WebSocket connections
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      console.log('Terminating stale WebSocket connection');
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('error', (error) => {
  console.error('WebSocket server error:', error);
});

// Clean up interval on server close
wss.on('close', () => {
  clearInterval(interval);
});

// Express routes
app.use(cors());
app.use(express.json());

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

// Graceful shutdown handler
function shutdown() {
  console.log('\nShutting down gracefully...');
  
  // Close WebSocket server
  wss.close(() => {
    console.log('WebSocket server closed');
  });

  // Close MQTT connection
  mqttClient.end(() => {
    console.log('MQTT client disconnected');
  });

  // Close HTTP server
  server.close(() => {
    console.log('HTTP server closed');
    process.exit(0);
  });

  // Force exit if graceful shutdown fails
  setTimeout(() => {
    console.error('Could not close connections in time, forcefully shutting down');
    process.exit(1);
  }, 10000);
}

// Process error handlers
process.on('unhandledRejection', (reason, promise) => {
  console.error('Unhandled Rejection at:', promise, 'reason:', reason);
});

process.on('uncaughtException', (error) => {
  console.error('Uncaught Exception:', error);
  shutdown();
});

// Handle termination signals
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// Start server
server.listen(port, () => {
  console.log(`Server running on port ${port}`);
  console.log('MQTT broker: mqtt://localhost:1883');
  console.log('WebSocket: ws://localhost:' + port);
});