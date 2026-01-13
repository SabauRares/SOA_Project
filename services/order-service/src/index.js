const express = require('express');
const helmet = require('helmet');
const cors = require('cors');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');
const { body, validationResult } = require('express-validator');
const winston = require('winston');
const axios = require('axios');

// ===========================================
// CONFIGURATION
// ===========================================

const PORT = process.env.PORT || 3003;
const USER_SERVICE_URL = process.env.USER_SERVICE_URL || 'http://user-service:3001';
const PRODUCT_SERVICE_URL = process.env.PRODUCT_SERVICE_URL || 'http://product-service:3002';

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [new winston.transports.Console()],
});

// ===========================================
// DATABASE CONNECTION
// ===========================================

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

// ===========================================
// REDIS CONNECTION
// ===========================================

let redis;
const initRedis = async () => {
  try {
    redis = new Redis(process.env.REDIS_URL || 'redis://localhost:6379');
    redis.on('connect', () => logger.info('Redis connected'));
    redis.on('error', (err) => logger.error('Redis error:', err));
  } catch (error) {
    logger.error('Failed to connect to Redis:', error);
  }
};

// ===========================================
// RABBITMQ CONNECTION
// ===========================================

let rabbitChannel;
const initRabbitMQ = async () => {
  try {
    const connection = await amqp.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
    rabbitChannel = await connection.createChannel();
    
    // Declare exchanges and queues
    await rabbitChannel.assertExchange('order-events', 'topic', { durable: true });
    await rabbitChannel.assertQueue('order-notifications', { durable: true });
    await rabbitChannel.bindQueue('order-notifications', 'order-events', 'order.*');
    
    logger.info('RabbitMQ connected and configured');
  } catch (error) {
    logger.error('Failed to connect to RabbitMQ:', error);
    setTimeout(initRabbitMQ, 5000);
  }
};

// ===========================================
// KAFKA CONNECTION
// ===========================================

let kafkaProducer;
const kafka = new Kafka({
  clientId: 'order-service',
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

const initKafka = async () => {
  try {
    kafkaProducer = kafka.producer();
    await kafkaProducer.connect();
    logger.info('Kafka producer connected');
  } catch (error) {
    logger.error('Failed to connect to Kafka:', error);
    setTimeout(initKafka, 5000);
  }
};

// ===========================================
// EXPRESS APP SETUP
// ===========================================

const app = express();

app.use(helmet());
app.use(cors());
app.use(express.json());

app.use((req, res, next) => {
  logger.info(`${req.method} ${req.path}`);
  next();
});

// ===========================================
// AUTHENTICATION MIDDLEWARE
// ===========================================

const authenticateToken = async (req, res, next) => {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1];

  if (!token) {
    return res.status(401).json({ error: 'Access token required' });
  }

  try {
    const response = await axios.post(`${USER_SERVICE_URL}/api/users/verify-token`, { token });
    
    if (!response.data.valid) {
      return res.status(401).json({ error: response.data.error || 'Invalid token' });
    }
    
    req.user = response.data.user;
    next();
  } catch (error) {
    logger.error('Token verification error:', error.message);
    return res.status(401).json({ error: 'Token verification failed' });
  }
};

const requireRole = (...roles) => {
  return (req, res, next) => {
    if (!roles.includes(req.user.role)) {
      return res.status(403).json({ error: 'Insufficient permissions' });
    }
    next();
  };
};

// ===========================================
// HELPER FUNCTIONS
// ===========================================

const publishEvent = async (routingKey, data) => {
  if (rabbitChannel) {
    rabbitChannel.publish(
      'order-events',
      routingKey,
      Buffer.from(JSON.stringify(data)),
      { persistent: true }
    );
  }

  if (kafkaProducer) {
    await kafkaProducer.send({
      topic: 'order-events',
      messages: [{ key: routingKey, value: JSON.stringify(data) }]
    });
  }
};

const getProductDetails = async (productId) => {
  try {
    const response = await axios.get(`${PRODUCT_SERVICE_URL}/api/products/${productId}`);
    return response.data;
  } catch (error) {
    logger.error(`Failed to get product ${productId}:`, error.message);
    return null;
  }
};

// Order status enum
const ORDER_STATUS = {
  PENDING: 'pending',
  CONFIRMED: 'confirmed',
  PROCESSING: 'processing',
  SHIPPED: 'shipped',
  DELIVERED: 'delivered',
  CANCELLED: 'cancelled'
};

// ===========================================
// ORDER ROUTES
// ===========================================

// Create order
app.post('/api/orders',
  authenticateToken,
  [
    body('items').isArray({ min: 1 }),
    body('items.*.productId').isInt({ min: 1 }),
    body('items.*.quantity').isInt({ min: 1 }),
    body('shippingAddress').trim().notEmpty()
  ],
  async (req, res) => {
    const client = await pool.connect();
    
    try {
      const errors = validationResult(req);
      if (!errors.isEmpty()) {
        return res.status(400).json({ errors: errors.array() });
      }

      const { items, shippingAddress } = req.body;
      const userId = req.user.userId;

      // Start transaction
      await client.query('BEGIN');

      // Calculate total and validate products
      let totalAmount = 0;
      const orderItems = [];

      for (const item of items) {
        const product = await getProductDetails(item.productId);
        
        if (!product) {
          await client.query('ROLLBACK');
          return res.status(400).json({ error: `Product ${item.productId} not found` });
        }

        if (product.stockQuantity < item.quantity) {
          await client.query('ROLLBACK');
          return res.status(400).json({ 
            error: `Insufficient stock for ${product.name}. Available: ${product.stockQuantity}` 
          });
        }

        const itemTotal = product.price * item.quantity;
        totalAmount += itemTotal;
        
        orderItems.push({
          productId: product.id,
          productName: product.name,
          quantity: item.quantity,
          unitPrice: product.price
        });
      }

      // Create order
      const orderResult = await client.query(
        `INSERT INTO orders (user_id, status, total_amount, shipping_address)
         VALUES ($1, $2, $3, $4)
         RETURNING *`,
        [userId, ORDER_STATUS.PENDING, totalAmount, shippingAddress]
      );

      const order = orderResult.rows[0];

      // Create order items
      for (const item of orderItems) {
        await client.query(
          `INSERT INTO order_items (order_id, product_id, quantity, unit_price)
           VALUES ($1, $2, $3, $4)`,
          [order.id, item.productId, item.quantity, item.unitPrice]
        );
      }

      // Commit transaction
      await client.query('COMMIT');

      // Publish order created event (for stock update and notifications)
      await publishEvent('order.created', {
        orderId: order.id,
        userId: userId,
        items: orderItems,
        totalAmount: totalAmount,
        status: ORDER_STATUS.PENDING,
        timestamp: new Date().toISOString()
      });

      logger.info(`Order created: ${order.id} for user ${userId}`);

      res.status(201).json({
        id: order.id,
        userId: order.user_id,
        status: order.status,
        totalAmount: parseFloat(order.total_amount),
        shippingAddress: order.shipping_address,
        items: orderItems,
        createdAt: order.created_at
      });
    } catch (error) {
      await client.query('ROLLBACK');
      logger.error('Create order error:', error);
      res.status(500).json({ error: 'Internal server error' });
    } finally {
      client.release();
    }
  }
);

// Get user's orders
app.get('/api/orders', authenticateToken, async (req, res) => {
  try {
    const { page = 1, limit = 10, status } = req.query;
    const offset = (page - 1) * limit;
    const userId = req.user.userId;

    let queryText = 'SELECT * FROM orders WHERE user_id = $1';
    const queryParams = [userId];

    if (status) {
      queryText += ' AND status = $2';
      queryParams.push(status);
    }

    queryText += ' ORDER BY created_at DESC LIMIT $' + (queryParams.length + 1) + ' OFFSET $' + (queryParams.length + 2);
    queryParams.push(limit, offset);

    const ordersResult = await pool.query(queryText, queryParams);

    // Get order items for each order
    const orders = await Promise.all(ordersResult.rows.map(async (order) => {
      const itemsResult = await pool.query(
        `SELECT oi.*, p.name as product_name 
         FROM order_items oi 
         LEFT JOIN products p ON oi.product_id = p.id
         WHERE oi.order_id = $1`,
        [order.id]
      );

      return {
        id: order.id,
        status: order.status,
        totalAmount: parseFloat(order.total_amount),
        shippingAddress: order.shipping_address,
        items: itemsResult.rows.map(item => ({
          productId: item.product_id,
          productName: item.product_name,
          quantity: item.quantity,
          unitPrice: parseFloat(item.unit_price)
        })),
        createdAt: order.created_at,
        updatedAt: order.updated_at
      };
    }));

    // Get total count
    let countQuery = 'SELECT COUNT(*) FROM orders WHERE user_id = $1';
    const countParams = [userId];
    if (status) {
      countQuery += ' AND status = $2';
      countParams.push(status);
    }
    
    const countResult = await pool.query(countQuery, countParams);
    const total = parseInt(countResult.rows[0].count);

    res.json({
      orders,
      pagination: {
        page: parseInt(page),
        limit: parseInt(limit),
        total,
        pages: Math.ceil(total / limit)
      }
    });
  } catch (error) {
    logger.error('Get orders error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get single order
app.get('/api/orders/:id', authenticateToken, async (req, res) => {
  try {
    const { id } = req.params;
    const userId = req.user.userId;

    const orderResult = await pool.query(
      'SELECT * FROM orders WHERE id = $1 AND user_id = $2',
      [id, userId]
    );

    if (orderResult.rows.length === 0) {
      return res.status(404).json({ error: 'Order not found' });
    }

    const order = orderResult.rows[0];

    const itemsResult = await pool.query(
      `SELECT oi.*, p.name as product_name 
       FROM order_items oi 
       LEFT JOIN products p ON oi.product_id = p.id
       WHERE oi.order_id = $1`,
      [id]
    );

    res.json({
      id: order.id,
      status: order.status,
      totalAmount: parseFloat(order.total_amount),
      shippingAddress: order.shipping_address,
      items: itemsResult.rows.map(item => ({
        productId: item.product_id,
        productName: item.product_name,
        quantity: item.quantity,
        unitPrice: parseFloat(item.unit_price)
      })),
      createdAt: order.created_at,
      updatedAt: order.updated_at
    });
  } catch (error) {
    logger.error('Get order error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Update order status (admin only)
app.patch('/api/orders/:id/status',
  authenticateToken,
  requireRole('admin'),
  [body('status').isIn(Object.values(ORDER_STATUS))],
  async (req, res) => {
    try {
      const errors = validationResult(req);
      if (!errors.isEmpty()) {
        return res.status(400).json({ errors: errors.array() });
      }

      const { id } = req.params;
      const { status } = req.body;

      const result = await pool.query(
        `UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2 RETURNING *`,
        [status, id]
      );

      if (result.rows.length === 0) {
        return res.status(404).json({ error: 'Order not found' });
      }

      const order = result.rows[0];

      // Publish status update event
      await publishEvent('order.status_updated', {
        orderId: order.id,
        userId: order.user_id,
        newStatus: status,
        timestamp: new Date().toISOString()
      });

      logger.info(`Order ${id} status updated to ${status}`);

      res.json({
        id: order.id,
        status: order.status,
        totalAmount: parseFloat(order.total_amount),
        updatedAt: order.updated_at
      });
    } catch (error) {
      logger.error('Update order status error:', error);
      res.status(500).json({ error: 'Internal server error' });
    }
  }
);

// Cancel order
app.post('/api/orders/:id/cancel', authenticateToken, async (req, res) => {
  try {
    const { id } = req.params;
    const userId = req.user.userId;

    const orderResult = await pool.query(
      'SELECT * FROM orders WHERE id = $1 AND user_id = $2',
      [id, userId]
    );

    if (orderResult.rows.length === 0) {
      return res.status(404).json({ error: 'Order not found' });
    }

    const order = orderResult.rows[0];

    // Can only cancel pending or confirmed orders
    if (!['pending', 'confirmed'].includes(order.status)) {
      return res.status(400).json({ 
        error: 'Cannot cancel order in current status' 
      });
    }

    const result = await pool.query(
      `UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2 RETURNING *`,
      [ORDER_STATUS.CANCELLED, id]
    );

    const updatedOrder = result.rows[0];

    // Publish cancellation event
    await publishEvent('order.cancelled', {
      orderId: updatedOrder.id,
      userId: userId,
      timestamp: new Date().toISOString()
    });

    logger.info(`Order ${id} cancelled by user ${userId}`);

    res.json({
      id: updatedOrder.id,
      status: updatedOrder.status,
      message: 'Order cancelled successfully'
    });
  } catch (error) {
    logger.error('Cancel order error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get all orders (admin only)
app.get('/api/orders/admin/all', authenticateToken, requireRole('admin'), async (req, res) => {
  try {
    const { page = 1, limit = 10, status, userId } = req.query;
    const offset = (page - 1) * limit;

    let queryText = 'SELECT * FROM orders WHERE 1=1';
    const queryParams = [];
    let paramCount = 0;

    if (status) {
      paramCount++;
      queryText += ` AND status = $${paramCount}`;
      queryParams.push(status);
    }

    if (userId) {
      paramCount++;
      queryText += ` AND user_id = $${paramCount}`;
      queryParams.push(userId);
    }

    queryText += ` ORDER BY created_at DESC LIMIT $${paramCount + 1} OFFSET $${paramCount + 2}`;
    queryParams.push(limit, offset);

    const ordersResult = await pool.query(queryText, queryParams);

    // Get total count
    let countQuery = 'SELECT COUNT(*) FROM orders WHERE 1=1';
    const countParams = [];
    paramCount = 0;

    if (status) {
      paramCount++;
      countQuery += ` AND status = $${paramCount}`;
      countParams.push(status);
    }

    if (userId) {
      paramCount++;
      countQuery += ` AND user_id = $${paramCount}`;
      countParams.push(userId);
    }

    const countResult = await pool.query(countQuery, countParams);
    const total = parseInt(countResult.rows[0].count);

    res.json({
      orders: ordersResult.rows.map(order => ({
        id: order.id,
        userId: order.user_id,
        status: order.status,
        totalAmount: parseFloat(order.total_amount),
        shippingAddress: order.shipping_address,
        createdAt: order.created_at,
        updatedAt: order.updated_at
      })),
      pagination: {
        page: parseInt(page),
        limit: parseInt(limit),
        total,
        pages: Math.ceil(total / limit)
      }
    });
  } catch (error) {
    logger.error('Get all orders error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// ===========================================
// HEALTH CHECK
// ===========================================

app.get('/health', async (req, res) => {
  const health = {
    status: 'healthy',
    service: 'order-service',
    timestamp: new Date().toISOString(),
    checks: {
      database: 'unknown',
      redis: 'unknown',
      rabbitmq: 'unknown',
      kafka: 'unknown'
    }
  };

  try {
    await pool.query('SELECT 1');
    health.checks.database = 'healthy';
  } catch (error) {
    health.checks.database = 'unhealthy';
    health.status = 'degraded';
  }

  if (redis) {
    try {
      await redis.ping();
      health.checks.redis = 'healthy';
    } catch (error) {
      health.checks.redis = 'unhealthy';
    }
  }

  health.checks.rabbitmq = rabbitChannel ? 'healthy' : 'unhealthy';
  health.checks.kafka = kafkaProducer ? 'healthy' : 'unhealthy';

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

    app.listen(PORT, () => {
      logger.info(`Order Service running on port ${PORT}`);
    });
  } catch (error) {
    logger.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();

