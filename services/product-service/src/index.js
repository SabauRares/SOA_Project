const express = require('express');
const helmet = require('helmet');
const cors = require('cors');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');
const { body, query, validationResult } = require('express-validator');
const winston = require('winston');
const axios = require('axios');

// ===========================================
// CONFIGURATION
// ===========================================

const PORT = process.env.PORT || 3002;
const USER_SERVICE_URL = process.env.USER_SERVICE_URL || 'http://user-service:3001';
const CACHE_TTL = 300; // 5 minutes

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
    await rabbitChannel.assertExchange('product-events', 'topic', { durable: true });
    await rabbitChannel.assertQueue('product-notifications', { durable: true });
    await rabbitChannel.bindQueue('product-notifications', 'product-events', 'product.*');
    
    // Listen for order events to update stock
    await rabbitChannel.assertQueue('product-stock-updates', { durable: true });
    await rabbitChannel.bindQueue('product-stock-updates', 'order-events', 'order.created');
    
    rabbitChannel.consume('product-stock-updates', async (msg) => {
      if (msg) {
        try {
          const event = JSON.parse(msg.content.toString());
          logger.info('Received stock update event:', event);
          
          // Update stock for ordered items
          for (const item of event.items || []) {
            await pool.query(
              'UPDATE products SET stock_quantity = stock_quantity - $1 WHERE id = $2',
              [item.quantity, item.productId]
            );
            
            // Invalidate cache
            if (redis) {
              await redis.del(`product:${item.productId}`);
              await redis.del('products:all');
            }
          }
          
          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing stock update:', error);
          rabbitChannel.nack(msg, false, true);
        }
      }
    });
    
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
  clientId: 'product-service',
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

// Request logging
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
    // Verify token with user service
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
      'product-events',
      routingKey,
      Buffer.from(JSON.stringify(data)),
      { persistent: true }
    );
  }

  if (kafkaProducer) {
    await kafkaProducer.send({
      topic: 'product-events',
      messages: [{ key: routingKey, value: JSON.stringify(data) }]
    });
  }
};

const getCachedData = async (key) => {
  if (!redis) return null;
  const data = await redis.get(key);
  return data ? JSON.parse(data) : null;
};

const setCachedData = async (key, data, ttl = CACHE_TTL) => {
  if (!redis) return;
  await redis.setex(key, ttl, JSON.stringify(data));
};

// ===========================================
// PRODUCT ROUTES
// ===========================================

// Get all products
app.get('/api/products', async (req, res) => {
  try {
    const { page = 1, limit = 10, category, search, minPrice, maxPrice, sortBy = 'created_at', sortOrder = 'desc' } = req.query;
    const offset = (page - 1) * limit;

    // Check cache for simple queries
    const cacheKey = `products:${JSON.stringify(req.query)}`;
    const cached = await getCachedData(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Build query
    let queryText = 'SELECT * FROM products WHERE 1=1';
    const queryParams = [];
    let paramCount = 0;

    if (category) {
      paramCount++;
      queryText += ` AND category = $${paramCount}`;
      queryParams.push(category);
    }

    if (search) {
      paramCount++;
      queryText += ` AND (name ILIKE $${paramCount} OR description ILIKE $${paramCount})`;
      queryParams.push(`%${search}%`);
    }

    if (minPrice) {
      paramCount++;
      queryText += ` AND price >= $${paramCount}`;
      queryParams.push(minPrice);
    }

    if (maxPrice) {
      paramCount++;
      queryText += ` AND price <= $${paramCount}`;
      queryParams.push(maxPrice);
    }

    // Validate sort column
    const allowedSortColumns = ['price', 'name', 'created_at', 'stock_quantity'];
    const sortColumn = allowedSortColumns.includes(sortBy) ? sortBy : 'created_at';
    const sortDirection = sortOrder.toLowerCase() === 'asc' ? 'ASC' : 'DESC';

    queryText += ` ORDER BY ${sortColumn} ${sortDirection}`;
    queryText += ` LIMIT $${paramCount + 1} OFFSET $${paramCount + 2}`;
    queryParams.push(limit, offset);

    const result = await pool.query(queryText, queryParams);

    // Get total count
    let countQuery = 'SELECT COUNT(*) FROM products WHERE 1=1';
    const countParams = [];
    paramCount = 0;

    if (category) {
      paramCount++;
      countQuery += ` AND category = $${paramCount}`;
      countParams.push(category);
    }

    if (search) {
      paramCount++;
      countQuery += ` AND (name ILIKE $${paramCount} OR description ILIKE $${paramCount})`;
      countParams.push(`%${search}%`);
    }

    if (minPrice) {
      paramCount++;
      countQuery += ` AND price >= $${paramCount}`;
      countParams.push(minPrice);
    }

    if (maxPrice) {
      paramCount++;
      countQuery += ` AND price <= $${paramCount}`;
      countParams.push(maxPrice);
    }

    const countResult = await pool.query(countQuery, countParams);
    const total = parseInt(countResult.rows[0].count);

    const response = {
      products: result.rows.map(p => ({
        id: p.id,
        name: p.name,
        description: p.description,
        price: parseFloat(p.price),
        stockQuantity: p.stock_quantity,
        category: p.category,
        imageUrl: p.image_url,
        createdAt: p.created_at
      })),
      pagination: {
        page: parseInt(page),
        limit: parseInt(limit),
        total,
        pages: Math.ceil(total / limit)
      }
    };

    // Cache the result
    await setCachedData(cacheKey, response);

    res.json(response);
  } catch (error) {
    logger.error('Get products error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get single product
app.get('/api/products/:id', async (req, res) => {
  try {
    const { id } = req.params;

    // Check cache
    const cached = await getCachedData(`product:${id}`);
    if (cached) {
      return res.json(cached);
    }

    const result = await pool.query('SELECT * FROM products WHERE id = $1', [id]);

    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Product not found' });
    }

    const p = result.rows[0];
    const product = {
      id: p.id,
      name: p.name,
      description: p.description,
      price: parseFloat(p.price),
      stockQuantity: p.stock_quantity,
      category: p.category,
      imageUrl: p.image_url,
      createdAt: p.created_at
    };

    // Cache the result
    await setCachedData(`product:${id}`, product);

    res.json(product);
  } catch (error) {
    logger.error('Get product error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Create product (admin only)
app.post('/api/products',
  authenticateToken,
  requireRole('admin'),
  [
    body('name').trim().notEmpty(),
    body('price').isFloat({ min: 0 }),
    body('stockQuantity').optional().isInt({ min: 0 }),
    body('category').optional().trim()
  ],
  async (req, res) => {
    try {
      const errors = validationResult(req);
      if (!errors.isEmpty()) {
        return res.status(400).json({ errors: errors.array() });
      }

      const { name, description, price, stockQuantity = 0, category, imageUrl } = req.body;

      const result = await pool.query(
        `INSERT INTO products (name, description, price, stock_quantity, category, image_url)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING *`,
        [name, description, price, stockQuantity, category, imageUrl]
      );

      const p = result.rows[0];
      const product = {
        id: p.id,
        name: p.name,
        description: p.description,
        price: parseFloat(p.price),
        stockQuantity: p.stock_quantity,
        category: p.category,
        imageUrl: p.image_url,
        createdAt: p.created_at
      };

      // Invalidate list cache
      if (redis) {
        const keys = await redis.keys('products:*');
        if (keys.length > 0) {
          await redis.del(...keys);
        }
      }

      // Publish event
      await publishEvent('product.created', {
        productId: product.id,
        name: product.name,
        price: product.price,
        timestamp: new Date().toISOString()
      });

      logger.info(`Product created: ${product.name}`);
      res.status(201).json(product);
    } catch (error) {
      logger.error('Create product error:', error);
      res.status(500).json({ error: 'Internal server error' });
    }
  }
);

// Update product (admin only)
app.put('/api/products/:id',
  authenticateToken,
  requireRole('admin'),
  async (req, res) => {
    try {
      const { id } = req.params;
      const { name, description, price, stockQuantity, category, imageUrl } = req.body;

      const result = await pool.query(
        `UPDATE products 
         SET name = COALESCE($1, name),
             description = COALESCE($2, description),
             price = COALESCE($3, price),
             stock_quantity = COALESCE($4, stock_quantity),
             category = COALESCE($5, category),
             image_url = COALESCE($6, image_url),
             updated_at = NOW()
         WHERE id = $7
         RETURNING *`,
        [name, description, price, stockQuantity, category, imageUrl, id]
      );

      if (result.rows.length === 0) {
        return res.status(404).json({ error: 'Product not found' });
      }

      const p = result.rows[0];
      const product = {
        id: p.id,
        name: p.name,
        description: p.description,
        price: parseFloat(p.price),
        stockQuantity: p.stock_quantity,
        category: p.category,
        imageUrl: p.image_url,
        createdAt: p.created_at
      };

      // Invalidate cache
      if (redis) {
        await redis.del(`product:${id}`);
        const keys = await redis.keys('products:*');
        if (keys.length > 0) {
          await redis.del(...keys);
        }
      }

      // Publish event
      await publishEvent('product.updated', {
        productId: product.id,
        timestamp: new Date().toISOString()
      });

      res.json(product);
    } catch (error) {
      logger.error('Update product error:', error);
      res.status(500).json({ error: 'Internal server error' });
    }
  }
);

// Delete product (admin only)
app.delete('/api/products/:id', authenticateToken, requireRole('admin'), async (req, res) => {
  try {
    const { id } = req.params;

    const result = await pool.query('DELETE FROM products WHERE id = $1 RETURNING id', [id]);

    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Product not found' });
    }

    // Invalidate cache
    if (redis) {
      await redis.del(`product:${id}`);
      const keys = await redis.keys('products:*');
      if (keys.length > 0) {
        await redis.del(...keys);
      }
    }

    // Publish event
    await publishEvent('product.deleted', {
      productId: parseInt(id),
      timestamp: new Date().toISOString()
    });

    res.json({ message: 'Product deleted successfully' });
  } catch (error) {
    logger.error('Delete product error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get categories
app.get('/api/products/meta/categories', async (req, res) => {
  try {
    const cached = await getCachedData('categories');
    if (cached) {
      return res.json(cached);
    }

    const result = await pool.query(
      'SELECT DISTINCT category FROM products WHERE category IS NOT NULL ORDER BY category'
    );

    const categories = result.rows.map(r => r.category);
    await setCachedData('categories', categories, 3600);

    res.json(categories);
  } catch (error) {
    logger.error('Get categories error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// ===========================================
// HEALTH CHECK
// ===========================================

app.get('/health', async (req, res) => {
  const health = {
    status: 'healthy',
    service: 'product-service',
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
      logger.info(`Product Service running on port ${PORT}`);
    });
  } catch (error) {
    logger.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();

