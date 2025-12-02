import { WebSocket, WebSocketServer } from 'ws';

const PORT = process.env.PORT || 3000;
const MAX_MESSAGE_SIZE = parseInt(process.env.MAX_MESSAGE_SIZE || '10000'); // 10KB default
const MAX_CONNECTIONS = parseInt(process.env.MAX_CONNECTIONS || '1000');
const MAX_ROOMS_PER_CLIENT = parseInt(process.env.MAX_ROOMS_PER_CLIENT || '10');
const RATE_LIMIT_WINDOW = parseInt(process.env.RATE_LIMIT_WINDOW || '60000'); // 1 dakika
const RATE_LIMIT_MAX_MESSAGES = parseInt(process.env.RATE_LIMIT_MAX_MESSAGES || '100');
const ALLOWED_ORIGINS = process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(',') : null;
const PING_INTERVAL = parseInt(process.env.PING_INTERVAL || '30000'); // 30 saniye
const CONNECTION_TIMEOUT = parseInt(process.env.CONNECTION_TIMEOUT || '120000'); // 2 dakika

const wss = new WebSocketServer({
  port: PORT,
  maxPayload: MAX_MESSAGE_SIZE,
  perMessageDeflate: false // Güvenlik için devre dışı
});

const clients = new Set();
const rooms = new Map();
const clientRooms = new Map();
const clientMetadata = new Map(); // IP, rate limit, ping tracking
const rateLimitMap = new Map(); // IP bazlı rate limiting

// Rate limiting kontrolü
function checkRateLimit(ip) {
  const now = Date.now();
  const clientRate = rateLimitMap.get(ip) || { count: 0, resetTime: now + RATE_LIMIT_WINDOW };

  if (now > clientRate.resetTime) {
    clientRate.count = 0;
    clientRate.resetTime = now + RATE_LIMIT_WINDOW;
  }

  if (clientRate.count >= RATE_LIMIT_MAX_MESSAGES) {
    return false;
  }

  clientRate.count++;
  rateLimitMap.set(ip, clientRate);
  return true;
}

// Origin kontrolü
function validateOrigin(origin) {
  if (!ALLOWED_ORIGINS) return true; // Eğer belirtilmemişse tüm origin'lere izin ver
  return ALLOWED_ORIGINS.includes(origin);
}

// Room ID sanitization
function sanitizeRoomId(roomId) {
  if (!roomId || typeof roomId !== 'string') return null;
  // Sadece alfanumerik, tire ve alt çizgi karakterlerine izin ver
  const sanitized = roomId.replace(/[^a-zA-Z0-9_-]/g, '');
  // Maksimum uzunluk kontrolü
  if (sanitized.length > 100 || sanitized.length === 0) return null;
  return sanitized;
}

// Mesaj validasyonu
function validateMessage(msg) {
  if (!msg || typeof msg !== 'object') return false;
  if (msg.event && typeof msg.event !== 'string') return false;
  if (msg.event && msg.event.length > 50) return false;
  if (msg.roomId && !sanitizeRoomId(msg.roomId)) return false;
  return true;
}

function broadcastToRoom(roomId, message) {
  const roomClients = rooms.get(roomId);
  if (roomClients) {
    roomClients.forEach(client => {
      if (client.readyState === WebSocket.OPEN) {
        try {
          client.send(message);
        } catch (error) {
          console.error('Broadcast error:', error);
        }
      }
    });
  }
}

function joinRoom(ws, roomId) {
  const sanitizedRoomId = sanitizeRoomId(roomId);
  if (!sanitizedRoomId) {
    ws.send(JSON.stringify({
      event: 'error',
      message: 'Geçersiz room ID'
    }));
    return false;
  }

  const wsRooms = clientRooms.get(ws);
  if (wsRooms && wsRooms.size >= MAX_ROOMS_PER_CLIENT) {
    ws.send(JSON.stringify({
      event: 'error',
      message: `Maksimum ${MAX_ROOMS_PER_CLIENT} room'a katılabilirsiniz`
    }));
    return false;
  }

  if (!rooms.has(sanitizedRoomId)) {
    rooms.set(sanitizedRoomId, new Set());
  }
  rooms.get(sanitizedRoomId).add(ws);

  if (!clientRooms.has(ws)) {
    clientRooms.set(ws, new Set());
  }
  clientRooms.get(ws).add(sanitizedRoomId);
  console.log(`Client joined room: ${sanitizedRoomId}`);
  return true;
}

function leaveRoom(ws, roomId) {
  const roomClients = rooms.get(roomId);
  if (roomClients) {
    roomClients.delete(ws);
    if (roomClients.size === 0) {
      rooms.delete(roomId);
    }
  }

  const wsRooms = clientRooms.get(ws);
  if (wsRooms) {
    wsRooms.delete(roomId);
  }
  console.log(`Client left room: ${roomId}`);
}

function leaveAllRooms(ws) {
  const wsRooms = clientRooms.get(ws);
  if (wsRooms) {
    wsRooms.forEach(roomId => {
      leaveRoom(ws, roomId);
    });
  }
  clientRooms.delete(ws);
}

wss.on('connection', (ws, req) => {
  // Bağlantı sayısı kontrolü
  if (clients.size >= MAX_CONNECTIONS) {
    ws.close(1013, 'Server is at capacity');
    console.log('Connection rejected: Max connections reached');
    return;
  }

  // Origin kontrolü
  const origin = req.headers.origin;
  if (!validateOrigin(origin)) {
    ws.close(1008, 'Origin not allowed');
    console.log(`Connection rejected: Invalid origin ${origin}`);
    return;
  }

  // IP adresini al
  const ip = req.socket.remoteAddress || req.headers['x-forwarded-for'] || 'unknown';

  // Rate limiting kontrolü
  if (!checkRateLimit(ip)) {
    ws.close(1008, 'Rate limit exceeded');
    console.log(`Connection rejected: Rate limit exceeded for ${ip}`);
    return;
  }

  // Client metadata oluştur
  const metadata = {
    ip,
    connectedAt: Date.now(),
    lastPing: Date.now(),
    messageCount: 0
  };
  clientMetadata.set(ws, metadata);

  clients.add(ws);
  console.log(`New client connected from ${ip}`);

  // Ping interval - bağlantıyı canlı tut
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
      metadata.lastPing = Date.now();
    }
  }, PING_INTERVAL);

  // Connection timeout - uzun süre ping gelmezse kapat
  const timeout = setTimeout(() => {
    const now = Date.now();
    if (now - metadata.lastPing > CONNECTION_TIMEOUT) {
      ws.close(1000, 'Connection timeout');
      console.log(`Connection timeout for ${ip}`);
    }
  }, CONNECTION_TIMEOUT);

  ws.on('pong', () => {
    metadata.lastPing = Date.now();
  });

  ws.on('message', (message, isBinary) => {
    // Mesaj boyutu kontrolü
    if (message.length > MAX_MESSAGE_SIZE) {
      ws.send(JSON.stringify({
        event: 'error',
        message: 'Mesaj çok büyük'
      }));
      console.log(`Message too large from ${ip}: ${message.length} bytes`);
      return;
    }

    // Rate limiting kontrolü
    if (!checkRateLimit(ip)) {
      ws.send(JSON.stringify({
        event: 'error',
        message: 'Rate limit aşıldı'
      }));
      return;
    }

    metadata.messageCount++;

    try {
      const msgStr = message.toString();
      const msg = JSON.parse(msgStr);

      // Mesaj validasyonu
      if (!validateMessage(msg)) {
        ws.send(JSON.stringify({
          event: 'error',
          message: 'Geçersiz mesaj formatı'
        }));
        return;
      }

      if (msg.event === 'join-room' && msg.roomId) {
        joinRoom(ws, msg.roomId);
        return;
      }

      if (msg.event === 'leave-room' && msg.roomId) {
        const sanitizedRoomId = sanitizeRoomId(msg.roomId);
        if (sanitizedRoomId) {
          leaveRoom(ws, sanitizedRoomId);
        }
        return;
      }

      if (msg.event === 'ping') {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ event: 'pong' }));
        }
        return;
      }

      // Mesajı sadece room'lara gönder
      const wsRooms = clientRooms.get(ws);
      if (wsRooms && wsRooms.size > 0) {
        wsRooms.forEach(roomId => {
          broadcastToRoom(roomId, msgStr);
        });
      } else {
        ws.send(JSON.stringify({
          event: 'error',
          message: 'Mesaj göndermek için önce bir room\'a katılmalısınız'
        }));
      }
    } catch (error) {
      console.error(`Message parse error from ${ip}:`, error);
      ws.send(JSON.stringify({
        event: 'error',
        message: 'Mesaj parse hatası'
      }));
    }
  });

  ws.on('close', () => {
    clearInterval(pingInterval);
    clearTimeout(timeout);
    leaveAllRooms(ws);
    clients.delete(ws);
    clientMetadata.delete(ws);
    rateLimitMap.delete(ip);
    console.log(`Client disconnected from ${ip}`);
  });

  ws.on('error', (error) => {
    console.error(`Client error from ${ip}:`, error);
  });
});

wss.on('listening', () => {
  console.log(`WebSocket sunucusu ws://localhost:${PORT} adresinde çalışıyor`);
});


