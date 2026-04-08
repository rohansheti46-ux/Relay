import { WebSocketServer, WebSocket } from 'ws';
import dgram from 'dgram';

const PORT = process.env.PORT || 3001;

const wss = new WebSocketServer({ port: PORT });

console.log(`[GalacticMC Relay] UDP relay started on port ${PORT}`);

wss.on('connection', (ws, req) => {
  let udpSocket = null;
  let target = null;
  let initialized = false;

  const origin = req.socket.remoteAddress;
  console.log(`[relay] New WebSocket connection from ${origin}`);

  ws.on('message', (data, isBinary) => {
    if (!initialized) {
      try {
        const info = JSON.parse(data.toString());
        if (!info.host || !info.port) {
          ws.close(1008, 'Invalid init');
          return;
        }
        target = { host: info.host, port: info.port };
        console.log(`[relay] ${origin} → UDP ${target.host}:${target.port}`);

        udpSocket = dgram.createSocket('udp4');

        udpSocket.on('message', (msg) => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(msg, { binary: true });
          }
        });

        udpSocket.on('error', (err) => {
          console.error(`[relay] UDP error: ${err.message}`);
          ws.close(1011, err.message);
        });

        udpSocket.bind(() => {
          initialized = true;
          ws.send(JSON.stringify({ ready: true }));
          console.log(`[relay] UDP socket bound, ready`);
        });
      } catch (err) {
        console.error(`[relay] Init error: ${err.message}`);
        ws.close(1008, 'Bad init message');
      }
    } else {
      if (udpSocket && target && isBinary) {
        udpSocket.send(data, 0, data.length, target.port, target.host);
      }
    }
  });

  ws.on('close', () => {
    console.log(`[relay] ${origin} disconnected`);
    if (udpSocket) {
      try { udpSocket.close(); } catch {}
      udpSocket = null;
    }
  });

  ws.on('error', (err) => {
    console.error(`[relay] WS error: ${err.message}`);
    if (udpSocket) {
      try { udpSocket.close(); } catch {}
    }
  });

  ws.send(JSON.stringify({ status: 'connected' }));
});

process.on('SIGTERM', () => {
  wss.close(() => process.exit(0));
});
