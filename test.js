// Test MQTT connection and message flow
import mqtt from 'mqtt';
import WebSocket from 'ws';

// MQTT client for publishing test messages
const mqttClient = mqtt.connect('mqtt://localhost:1883', {
  clientId: 'test-publisher'
});

// WebSocket client to verify messages are relayed
const ws = new WebSocket('ws://localhost:3000');

// Track test completion
let testsPassed = 0;
const totalTests = 2;

function runTests() {
  // Test 1: MQTT Connectivity
  mqttClient.on('connect', () => {
    console.log('✓ MQTT connection successful');
    testsPassed++;
    
    // Test 2: WebSocket message relay
    const testMessage = {
      deviceId: 'TEST-DEVICE',
      temp: 25.5,
      humidity: 60
    };

    // Publish test message
    mqttClient.publish('pharmachain/sensor/temp', JSON.stringify(testMessage));
  });

  // WebSocket message verification
  ws.on('message', (data) => {
    try {
      const message = JSON.parse(data.toString());
      if (message.topic === 'pharmachain/sensor/temp') {
        console.log('✓ WebSocket message relay successful');
        testsPassed++;
      }
    } catch (err) {
      console.error('Error parsing WebSocket message:', err);
    }
  });

  // Error handlers
  mqttClient.on('error', (err) => {
    console.error('MQTT Error:', err);
  });

  ws.on('error', (err) => {
    console.error('WebSocket Error:', err);
  });
}

// Run tests and exit
runTests();

setTimeout(() => {
  console.log(`\nTests completed: ${testsPassed}/${totalTests}`);
  mqttClient.end();
  ws.close();
  process.exit(testsPassed === totalTests ? 0 : 1);
}, 5000);