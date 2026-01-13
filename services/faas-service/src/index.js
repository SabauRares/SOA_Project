const express = require('express');
const helmet = require('helmet');
const cors = require('cors');
const amqp = require('amqplib');
const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid');
const winston = require('winston');

// ===========================================
// CONFIGURATION
// ===========================================

const PORT = process.env.PORT || 3005;
const FUNCTION_TIMEOUT = 30000; // 30 seconds max execution time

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
// FUNCTION STORE (In-memory for demo, use DB in production)
// ===========================================

const functions = new Map();

// Pre-defined functions
const predefinedFunctions = {
  'calculate-discount': {
    id: 'calculate-discount',
    name: 'Calculate Discount',
    description: 'Calculate discount based on order total and customer tier',
    handler: `
      module.exports = async function(input) {
        const { orderTotal, customerTier } = input;
        const discounts = { bronze: 0.05, silver: 0.10, gold: 0.15, platinum: 0.20 };
        const discountRate = discounts[customerTier] || 0;
        const discount = orderTotal * discountRate;
        return {
          originalTotal: orderTotal,
          customerTier,
          discountRate: discountRate * 100 + '%',
          discountAmount: discount.toFixed(2),
          finalTotal: (orderTotal - discount).toFixed(2)
        };
      }
    `,
    createdAt: new Date().toISOString()
  },
  'validate-email': {
    id: 'validate-email',
    name: 'Validate Email',
    description: 'Validate email format and domain',
    handler: `
      module.exports = async function(input) {
        const { email } = input;
        const emailRegex = /^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$/;
        const isValid = emailRegex.test(email);
        const domain = email.split('@')[1] || '';
        const isDisposable = ['tempmail.com', 'throwaway.com', 'mailinator.com'].includes(domain);
        return {
          email,
          isValid,
          domain,
          isDisposable,
          recommendation: isDisposable ? 'Consider using a permanent email' : 'Email looks good'
        };
      }
    `,
    createdAt: new Date().toISOString()
  },
  'calculate-shipping': {
    id: 'calculate-shipping',
    name: 'Calculate Shipping Cost',
    description: 'Calculate shipping cost based on weight and distance',
    handler: `
      module.exports = async function(input) {
        const { weight, distance, express } = input;
        const baseRate = 5.00;
        const weightRate = 0.50; // per kg
        const distanceRate = 0.02; // per km
        const expressMultiplier = express ? 2 : 1;
        
        const weightCost = weight * weightRate;
        const distanceCost = distance * distanceRate;
        const subtotal = baseRate + weightCost + distanceCost;
        const total = subtotal * expressMultiplier;
        
        return {
          breakdown: {
            baseRate,
            weightCost: weightCost.toFixed(2),
            distanceCost: distanceCost.toFixed(2),
            expressMultiplier
          },
          estimatedDays: express ? '1-2' : '5-7',
          totalCost: total.toFixed(2)
        };
      }
    `,
    createdAt: new Date().toISOString()
  },
  'generate-invoice-number': {
    id: 'generate-invoice-number',
    name: 'Generate Invoice Number',
    description: 'Generate unique invoice number with prefix',
    handler: `
      module.exports = async function(input) {
        const { prefix = 'INV', date } = input;
        const d = date ? new Date(date) : new Date();
        const year = d.getFullYear();
        const month = String(d.getMonth() + 1).padStart(2, '0');
        const day = String(d.getDate()).padStart(2, '0');
        const random = Math.floor(Math.random() * 10000).toString().padStart(4, '0');
        const invoiceNumber = prefix + '-' + year + month + day + '-' + random;
        return {
          invoiceNumber,
          generatedAt: d.toISOString(),
          prefix
        };
      }
    `,
    createdAt: new Date().toISOString()
  },
  'text-analysis': {
    id: 'text-analysis',
    name: 'Text Analysis',
    description: 'Analyze text for word count, character count, and reading time',
    handler: `
      module.exports = async function(input) {
        const { text } = input;
        const words = text.trim().split(/\\s+/).filter(w => w.length > 0);
        const sentences = text.split(/[.!?]+/).filter(s => s.trim().length > 0);
        const avgWordsPerMinute = 200;
        const readingTimeMinutes = Math.ceil(words.length / avgWordsPerMinute);
        
        return {
          characterCount: text.length,
          characterCountNoSpaces: text.replace(/\\s/g, '').length,
          wordCount: words.length,
          sentenceCount: sentences.length,
          avgWordLength: (text.replace(/\\s/g, '').length / words.length).toFixed(2),
          estimatedReadingTime: readingTimeMinutes + ' min'
        };
      }
    `,
    createdAt: new Date().toISOString()
  }
};

// Load predefined functions
Object.entries(predefinedFunctions).forEach(([id, fn]) => {
  functions.set(id, fn);
});

// ===========================================
// RABBITMQ CONNECTION
// ===========================================

let rabbitChannel;

const initRabbitMQ = async () => {
  try {
    const connection = await amqp.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
    rabbitChannel = await connection.createChannel();
    
    // Queue for async function invocations
    await rabbitChannel.assertQueue('faas-invocations', { durable: true });
    await rabbitChannel.assertQueue('faas-results', { durable: true });
    
    // Consume async invocations
    rabbitChannel.consume('faas-invocations', async (msg) => {
      if (msg) {
        try {
          const request = JSON.parse(msg.content.toString());
          logger.info(`Async invocation received for function: ${request.functionId}`);
          
          const result = await executeFunction(request.functionId, request.input);
          
          // Publish result
          rabbitChannel.sendToQueue(
            'faas-results',
            Buffer.from(JSON.stringify({
              requestId: request.requestId,
              functionId: request.functionId,
              result,
              timestamp: new Date().toISOString()
            })),
            { persistent: true }
          );
          
          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing async invocation:', error);
          rabbitChannel.nack(msg, false, false);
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
let kafkaConsumer;
const kafka = new Kafka({
  clientId: 'faas-service',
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
    
    kafkaConsumer = kafka.consumer({ groupId: 'faas-service-group' });
    await kafkaConsumer.connect();
    
    // Subscribe to function trigger events
    await kafkaConsumer.subscribe({ topic: 'faas-triggers', fromBeginning: false });
    
    await kafkaConsumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const request = JSON.parse(message.value.toString());
          logger.info(`Kafka trigger received for function: ${request.functionId}`);
          
          const result = await executeFunction(request.functionId, request.input);
          
          // Publish result to Kafka
          await kafkaProducer.send({
            topic: 'faas-results',
            messages: [{
              key: request.requestId,
              value: JSON.stringify({
                requestId: request.requestId,
                functionId: request.functionId,
                result,
                timestamp: new Date().toISOString()
              })
            }]
          });
        } catch (error) {
          logger.error('Error processing Kafka trigger:', error);
        }
      }
    });
    
    logger.info('Kafka producer and consumer connected');
  } catch (error) {
    logger.error('Failed to connect to Kafka:', error);
    setTimeout(initKafka, 5000);
  }
};

// ===========================================
// FUNCTION EXECUTION ENGINE
// ===========================================

const executeFunction = async (functionId, input) => {
  const fn = functions.get(functionId);
  
  if (!fn) {
    throw new Error(`Function '${functionId}' not found`);
  }
  
  const startTime = Date.now();
  
  try {
    // Create a sandboxed environment for function execution
    // Using simple eval-based execution for demo (use VM2 or isolated-vm in production)
    const wrappedCode = `
      (async () => {
        ${fn.handler}
        return await module.exports(input);
      })()
    `;
    
    // Create module mock
    const module = { exports: null };
    
    // Execute with timeout
    const result = await Promise.race([
      eval(`
        (async () => {
          const module = { exports: null };
          ${fn.handler}
          return await module.exports(${JSON.stringify(input)});
        })()
      `),
      new Promise((_, reject) => 
        setTimeout(() => reject(new Error('Function execution timeout')), FUNCTION_TIMEOUT)
      )
    ]);
    
    const executionTime = Date.now() - startTime;
    
    return {
      success: true,
      data: result,
      executionTime: `${executionTime}ms`,
      functionId
    };
  } catch (error) {
    const executionTime = Date.now() - startTime;
    logger.error(`Function execution error (${functionId}):`, error);
    
    return {
      success: false,
      error: error.message,
      executionTime: `${executionTime}ms`,
      functionId
    };
  }
};

// ===========================================
// EXPRESS APP SETUP
// ===========================================

const app = express();

app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '1mb' }));

app.use((req, res, next) => {
  logger.info(`${req.method} ${req.path}`);
  next();
});

// ===========================================
// FUNCTION ROUTES
// ===========================================

// List all functions
app.get('/api/functions', (req, res) => {
  const functionList = Array.from(functions.values()).map(fn => ({
    id: fn.id,
    name: fn.name,
    description: fn.description,
    createdAt: fn.createdAt
  }));
  
  res.json({ functions: functionList });
});

// Get function details
app.get('/api/functions/:id', (req, res) => {
  const fn = functions.get(req.params.id);
  
  if (!fn) {
    return res.status(404).json({ error: 'Function not found' });
  }
  
  res.json({
    id: fn.id,
    name: fn.name,
    description: fn.description,
    createdAt: fn.createdAt
  });
});

// Invoke function synchronously
app.post('/api/functions/:id/invoke', async (req, res) => {
  const functionId = req.params.id;
  const input = req.body;
  
  logger.info(`Invoking function: ${functionId}`, { input });
  
  try {
    const result = await executeFunction(functionId, input);
    
    if (result.success) {
      res.json(result);
    } else {
      res.status(400).json(result);
    }
  } catch (error) {
    logger.error(`Function invocation error:`, error);
    res.status(500).json({
      success: false,
      error: error.message,
      functionId
    });
  }
});

// Invoke function asynchronously (via message queue)
app.post('/api/functions/:id/invoke-async', async (req, res) => {
  const functionId = req.params.id;
  const input = req.body;
  const requestId = uuidv4();
  
  if (!functions.has(functionId)) {
    return res.status(404).json({ error: 'Function not found' });
  }
  
  logger.info(`Async invocation queued: ${functionId}`, { requestId });
  
  try {
    // Queue via RabbitMQ
    if (rabbitChannel) {
      rabbitChannel.sendToQueue(
        'faas-invocations',
        Buffer.from(JSON.stringify({ requestId, functionId, input })),
        { persistent: true }
      );
    }
    
    res.accepted.json({
      requestId,
      functionId,
      status: 'queued',
      message: 'Function invocation has been queued'
    });
  } catch (error) {
    logger.error(`Async invocation error:`, error);
    res.status(500).json({ error: 'Failed to queue function invocation' });
  }
});

// Create custom function
app.post('/api/functions', (req, res) => {
  const { name, description, handler } = req.body;
  
  if (!name || !handler) {
    return res.status(400).json({ error: 'Name and handler are required' });
  }
  
  const id = name.toLowerCase().replace(/\s+/g, '-');
  
  if (functions.has(id)) {
    return res.status(409).json({ error: 'Function with this name already exists' });
  }
  
  const fn = {
    id,
    name,
    description: description || '',
    handler,
    createdAt: new Date().toISOString()
  };
  
  functions.set(id, fn);
  
  logger.info(`Function created: ${id}`);
  
  res.status(201).json({
    id: fn.id,
    name: fn.name,
    description: fn.description,
    createdAt: fn.createdAt
  });
});

// Delete function
app.delete('/api/functions/:id', (req, res) => {
  const functionId = req.params.id;
  
  if (!functions.has(functionId)) {
    return res.status(404).json({ error: 'Function not found' });
  }
  
  // Prevent deletion of predefined functions
  if (predefinedFunctions[functionId]) {
    return res.status(403).json({ error: 'Cannot delete predefined functions' });
  }
  
  functions.delete(functionId);
  logger.info(`Function deleted: ${functionId}`);
  
  res.json({ message: 'Function deleted successfully' });
});

// ===========================================
// HEALTH CHECK
// ===========================================

app.get('/health', async (req, res) => {
  const health = {
    status: 'healthy',
    service: 'faas-service',
    timestamp: new Date().toISOString(),
    functionsLoaded: functions.size,
    checks: {
      rabbitmq: rabbitChannel ? 'healthy' : 'unhealthy',
      kafka: kafkaProducer ? 'healthy' : 'unhealthy'
    }
  };

  res.json(health);
});

// ===========================================
// START SERVER
// ===========================================

const startServer = async () => {
  try {
    await initRabbitMQ();
    await initKafka();

    app.listen(PORT, () => {
      logger.info(`FaaS Service running on port ${PORT}`);
      logger.info(`Loaded ${functions.size} functions`);
    });
  } catch (error) {
    logger.error('Failed to start server:', error);
    process.exit(1);
  }
};

startServer();

