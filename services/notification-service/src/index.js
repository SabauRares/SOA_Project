const express = require('express');
const { createServer } = require('http');
const WebSocket = require('ws');
const helmet = require('helmet');
const cors = require('cors');
const amqp = require('amqplib');
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');
const { v4: uuidv4 } = require('uuid');
const winston = require('winston');

// ===========================================
// CONFIGURATION
// ===========================================

const PORT = process.env.PORT || 3004;
const INSTANCE_ID = uuidv4().substring(0, 8);

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  defaultMeta: { instance: INSTANCE_ID },
  transports: [new winston.transports.Console()],
});

// ===========================================
// REDIS CONNECTION (for scalable WebSockets)
// ===========================================

let redisPub;
let redisSub;

const initRedis = async () => {
  try {
    const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
    
    // Publisher connection
    redisPub = new Redis(redisUrl);
    redisPub.on('connect', () => logger.info('Redis publisher connected'));
    redisPub.on('error', (err) => logger.error('Redis publisher error:', err));

    // Subscriber connection
    redisSub = new Redis(redisUrl);
    redisSub.on('connect', () => logger.info('Redis subscriber connected'));
    redisSub.on('error', (err) => logger.error('Redis subscriber error:', err));

    // Subscribe to notification channel
    await redisSub.subscribe('notifications');
    
    redisSub.on('message', (channel, message) => {
      if (channel === 'notifications') {
        try {
          const notification = JSON.parse(message);
          broadcastToClients(notification);
        } catch (error) {
          logger.error('Error parsing Redis message:', error);
        }
      }
    });

    logger.info('Redis pub/sub initialized');
  } catch (error) {
    logger.error('Failed to connect to Redis:', error);
    setTimeout(initRedis, 5000);
  }
};

// ===========================================
// RABBITMQ CONNECTION
// ===========================================

let rabbitChannel;

const initRabbitMQ = async () => {
  try {
    const connection = await amqp.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
    
    connection.on('error', (err) => {
      logger.error('RabbitMQ connection error:', err);
    });
    
    connection.on('close', () => {
      logger.warn('RabbitMQ connection closed, reconnecting...');
      rabbitChannel = null;
      setTimeout(initRabbitMQ, 5000);
    });
    
    rabbitChannel = await connection.createChannel();
    
    rabbitChannel.on('error', (err) => {
      logger.error('RabbitMQ channel error:', err);
    });
    
    // Declare exchanges (in case they don't exist yet)
    await rabbitChannel.assertExchange('user-events', 'topic', { durable: true });
    await rabbitChannel.assertExchange('order-events', 'topic', { durable: true });
    await rabbitChannel.assertExchange('product-events', 'topic', { durable: true });
    
    // Consume user events
    await rabbitChannel.assertQueue('notification-user-events', { durable: true });
    await rabbitChannel.bindQueue('notification-user-events', 'user-events', 'user.*');
    
    // Consume order events
    await rabbitChannel.assertQueue('notification-order-events', { durable: true });
    await rabbitChannel.bindQueue('notification-order-events', 'order-events', 'order.*');
    
    // Consume product events
    await rabbitChannel.assertQueue('notification-product-events', { durable: true });
    await rabbitChannel.bindQueue('notification-product-events', 'product-events', 'product.*');
    
    // Process user events
    rabbitChannel.consume('notification-user-events', async (msg) => {
      if (msg) {
        try {
          const event = JSON.parse(msg.content.toString());
          await processEvent('user', msg.fields.routingKey, event);
          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing user event:', error);
          rabbitChannel.nack(msg, false, true);
        }
      }
    });
    
    // Process order events
    rabbitChannel.consume('notification-order-events', async (msg) => {
      if (msg) {
        try {
          const event = JSON.parse(msg.content.toString());
          await processEvent('order', msg.fields.routingKey, event);
          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing order event:', error);
          rabbitChannel.nack(msg, false, true);
        }
      }
    });
    
    // Process product events
    rabbitChannel.consume('notification-product-events', async (msg) => {
      if (msg) {
        try {
          const event = JSON.parse(msg.content.toString());
          await processEvent('product', msg.fields.routingKey, event);
          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing product event:', error);
          rabbitChannel.nack(msg, false, true);
        }
      }
    });
    
    logger.info('RabbitMQ connected and consuming events');
  } catch (error) {
    logger.error('Failed to connect to RabbitMQ:', error);
    setTimeout(initRabbitMQ, 5000);
  }
};

// ===========================================
// KAFKA CONNECTION
// ===========================================

let kafkaConsumer;
const kafka = new Kafka({
  clientId: `notification-service-${INSTANCE_ID}`,
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  retry: {
    initialRetryTime: 1000,
    retries: 15
  }
});

const initKafka = async () => {
  try {
    kafkaConsumer = kafka.consumer({ 
      groupId: 'notification-service-group',
      sessionTimeout: 30000,
      retry: { retries: 10 }
    });
    
    kafkaConsumer.on('consumer.crash', (err) => {
      logger.error('Kafka consumer crashed:', err);
      kafkaConsumer = null;
      setTimeout(initKafka, 10000);
    });
    
    await kafkaConsumer.connect();
    
    // Subscribe to all event topics (with auto-create)
    await kafkaConsumer.subscribe({ 
      topics: ['user-events', 'order-events', 'product-events'],
      fromBeginning: false 
    });
    
    await kafkaConsumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const event = JSON.parse(message.value.toString());
          const eventType = message.key ? message.key.toString() : 'unknown';
          const domain = topic.replace('-events', '');
          
          logger.info(`Kafka event received: ${topic} - ${eventType}`, { partition });
          await processEvent(domain, eventType, event);
        } catch (error) {
          logger.error('Error processing Kafka message:', error);
        }
      }
    });
    
    logger.info('Kafka consumer connected and listening');
  } catch (error) {
    logger.error('Failed to connect to Kafka:', error);
    kafkaConsumer = null;
    setTimeout(initKafka, 10000);
  }
};

// ===========================================
// EVENT PROCESSING
// ===========================================

const processEvent = async (domain, eventType, event) => {
  const notification = createNotification(domain, eventType, event);
  
  if (notification) {
    logger.info(`Processing notification: ${notification.type}`);
    
    // Publish to Redis for broadcasting across all instances
    if (redisPub) {
      await redisPub.publish('notifications', JSON.stringify(notification));
    } else {
      // Fallback to local broadcast
      broadcastToClients(notification);
    }
  }
};

const createNotification = (domain, eventType, event) => {
  const timestamp = new Date().toISOString();
  
  switch (eventType) {
    case 'user.registered':
      return {
        id: uuidv4(),
        type: 'USER_REGISTERED',
        userId: event.userId,
        message: `Welcome! User ${event.email} has been registered.`,
        data: event,
        timestamp,
        broadcast: false
      };
      
    case 'user.login':
      return {
        id: uuidv4(),
        type: 'USER_LOGIN',
        userId: event.userId,
        message: 'User logged in successfully',
        data: event,
        timestamp,
        broadcast: false
      };
      
    case 'order.created':
      return {
        id: uuidv4(),
        type: 'ORDER_CREATED',
        userId: event.userId,
        message: `Order #${event.orderId} has been created`,
        data: event,
        timestamp,
        broadcast: false
      };
      
    case 'order.status_updated':
      return {
        id: uuidv4(),
        type: 'ORDER_STATUS_UPDATED',
        userId: event.userId,
        message: `Order #${event.orderId} status changed to ${event.newStatus}`,
        data: event,
        timestamp,
        broadcast: false
      };
      
    case 'order.cancelled':
      return {
        id: uuidv4(),
        type: 'ORDER_CANCELLED',
        userId: event.userId,
        message: `Order #${event.orderId} has been cancelled`,
        data: event,
        timestamp,
        broadcast: false
      };
      
    case 'product.created':
      return {
        id: uuidv4(),
        type: 'PRODUCT_CREATED',
        message: `New product "${event.name}" added to catalog`,
        data: event,
        timestamp,
        broadcast: true
      };
      
    case 'product.updated':
      return {
        id: uuidv4(),
        type: 'PRODUCT_UPDATED',
        message: `Product has been updated`,
        data: event,
        timestamp,
        broadcast: true
      };
      
    default:
      logger.info(`Unhandled event type: ${eventType}`);
      return null;
  }
};

// ===========================================
// WEBSOCKET SERVER
// ===========================================

// Map to store connected clients: userId -> Set of WebSocket connections
const clients = new Map();
// Map to store all connections (for broadcast)
const allConnections = new Set();

const initWebSocketServer = (server) => {
  const wss = new WebSocket.Server({ 
    server,
    path: '/ws',
    verifyClient: (info, callback) => {
      // Basic verification - in production, verify JWT token here
      callback(true);
    }
  });

  wss.on('connection', (ws, req) => {
    const connectionId = uuidv4();
    ws.connectionId = connectionId;
    ws.isAlive = true;
    
    logger.info(`WebSocket client connected: ${connectionId}`);
    allConnections.add(ws);
    
    // Handle authentication message
    ws.on('message', (data) => {
      try {
        const message = JSON.parse(data);
        
        if (message.type === 'AUTH') {
          // Associate connection with user
          const userId = message.userId;
          ws.userId = userId;
          
          if (!clients.has(userId)) {
            clients.set(userId, new Set());
          }
          clients.get(userId).add(ws);
          
          ws.send(JSON.stringify({
            type: 'AUTH_SUCCESS',
            connectionId,
            message: 'Successfully authenticated for notifications'
          }));
          
          logger.info(`WebSocket authenticated for user: ${userId}`);
        } else if (message.type === 'PING') {
          ws.send(JSON.stringify({ type: 'PONG', timestamp: Date.now() }));
        }
      } catch (error) {
        logger.error('Error processing WebSocket message:', error);
      }
    });

    // Handle pong for keep-alive
    ws.on('pong', () => {
      ws.isAlive = true;
    });

    // Handle disconnection
    ws.on('close', () => {
      logger.info(`WebSocket client disconnected: ${connectionId}`);
      allConnections.delete(ws);
      
      if (ws.userId && clients.has(ws.userId)) {
        clients.get(ws.userId).delete(ws);
        if (clients.get(ws.userId).size === 0) {
          clients.delete(ws.userId);
        }
      }
    });

    ws.on('error', (error) => {
      logger.error(`WebSocket error for ${connectionId}:`, error);
    });

    // Send welcome message
    ws.send(JSON.stringify({
      type: 'CONNECTED',
      connectionId,
      instance: INSTANCE_ID,
      message: 'Connected to notification service. Please authenticate.'
    }));
  });

  // Heartbeat interval to detect dead connections
  const heartbeatInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
      if (!ws.isAlive) {
        logger.info(`Terminating inactive connection: ${ws.connectionId}`);
        return ws.terminate();
      }
      ws.isAlive = false;
      ws.ping();
    });
  }, 30000);

  wss.on('close', () => {
    clearInterval(heartbeatInterval);
  });

  logger.info('WebSocket server initialized');
  return wss;
};

const broadcastToClients = (notification) => {
  const message = JSON.stringify(notification);
  
  if (notification.broadcast) {
    // Send to all connected clients
    allConnections.forEach((ws) => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(message);
      }
    });
    logger.info(`Broadcast notification sent to ${allConnections.size} clients`);
  } else if (notification.userId) {
    // Send to specific user
    const userConnections = clients.get(notification.userId);
    if (userConnections) {
      userConnections.forEach((ws) => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(message);
        }
      });
      logger.info(`Notification sent to user ${notification.userId}`);
    }
  }
};

// ===========================================
// EXPRESS APP SETUP
// ===========================================

const app = express();
const server = createServer(app);

app.use(helmet());
app.use(cors());
app.use(express.json());

// Request logging
app.use((req, res, next) => {
  logger.info(`${req.method} ${req.path}`);
  next();
});

// ===========================================
// REST ENDPOINTS
// ===========================================

// Get connection stats
app.get('/api/notifications/stats', (req, res) => {
  res.json({
    instance: INSTANCE_ID,
    totalConnections: allConnections.size,
    authenticatedUsers: clients.size,
    timestamp: new Date().toISOString()
  });
});

// Send notification via REST (internal use)
app.post('/api/notifications/send', async (req, res) => {
  try {
    const { userId, type, message, data, broadcast = false } = req.body;
    
    const notification = {
      id: uuidv4(),
      type,
      userId: broadcast ? undefined : userId,
      message,
      data,
      timestamp: new Date().toISOString(),
      broadcast
    };
    
    // Publish to Redis for all instances
    if (redisPub) {
      await redisPub.publish('notifications', JSON.stringify(notification));
    } else {
      broadcastToClients(notification);
    }
    
    res.json({ success: true, notificationId: notification.id });
  } catch (error) {
    logger.error('Error sending notification:', error);
    res.status(500).json({ error: 'Failed to send notification' });
  }
});

// Health check
app.get('/health', async (req, res) => {
  const health = {
    status: 'healthy',
    service: 'notification-service',
    instance: INSTANCE_ID,
    timestamp: new Date().toISOString(),
    connections: {
      websocket: allConnections.size,
      authenticatedUsers: clients.size
    },
    checks: {
      redis: 'unknown',
      rabbitmq: 'unknown',
      kafka: 'unknown'
    }
  };

  if (redisPub) {
    try {
      await redisPub.ping();
      health.checks.redis = 'healthy';
    } catch (error) {
      health.checks.redis = 'unhealthy';
      health.status = 'degraded';
    }
  }

  health.checks.rabbitmq = rabbitChannel ? 'healthy' : 'unhealthy';
  health.checks.kafka = kafkaConsumer ? 'healthy' : 'unhealthy';

  res.json(health);
});

// ===========================================
// START SERVER
// ===========================================

const startServer = async () => {
  try {
    await initRedis();
    await initRabbitMQ();
    await initKafka();
    
    initWebSocketServer(server);

    server.listen(PORT, () => {
      logger.info(`Notification Service running on port ${PORT} (instance: ${INSTANCE_ID})`);
    });
  } catch (error) {
    logger.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();

