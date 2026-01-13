# MicroShop - Microservices E-Commerce Platform

A comprehensive microservices-based e-commerce platform demonstrating modern distributed systems architecture.

## 🏗️ Architecture Overview

This project implements a complete microservices architecture with:

- **API Gateway**: Nginx-based load balancer and reverse proxy
- **Microservices**: 5 independent services (User, Product, Order, Notification, FaaS)
- **Message Broker**: RabbitMQ for async communication
- **Event Streaming**: Apache Kafka for event-driven architecture
- **Caching**: Redis for distributed caching and WebSocket scaling
- **Database**: PostgreSQL for persistent storage
- **Frontend**: Micro frontend architecture with shell application

## 🚀 Features

### Security
- ✅ JWT-based authentication with access/refresh tokens
- ✅ Role-based access control (RBAC)
- ✅ Token blacklisting for secure logout
- ✅ Password hashing with bcrypt
- ✅ Input validation and sanitization
- ✅ Security headers with Helmet.js
- ✅ Rate limiting

### Scalability
- ✅ Nginx load balancing (least_conn algorithm)
- ✅ Horizontal service scaling (multiple replicas)
- ✅ Redis pub/sub for WebSocket scaling
- ✅ Database connection pooling

### Communication
- ✅ RabbitMQ for message queuing
- ✅ Apache Kafka for event streaming
- ✅ WebSocket for real-time notifications
- ✅ REST APIs for synchronous communication

### Serverless
- ✅ FaaS (Function as a Service) for serverless functions
- ✅ Pre-built utility functions
- ✅ Custom function creation

### Frontend
- ✅ Micro frontend architecture
- ✅ Shell application with dynamic routing
- ✅ Real-time notifications via WebSocket
- ✅ Modern, responsive UI

## 📦 Services

| Service | Port | Description |
|---------|------|-------------|
| nginx | 80 | API Gateway / Load Balancer |
| user-service | 3001 | Authentication & User Management |
| product-service | 3002 | Product Catalog Management |
| order-service | 3003 | Order Processing |
| notification-service | 3004 | Real-time Notifications (WebSocket) |
| faas-service | 3005 | Serverless Functions |
| frontend-shell | 3000 | Main Web Application |

## 🛠️ Tech Stack

- **Backend**: Node.js, Express.js
- **Database**: PostgreSQL 15
- **Cache**: Redis 7
- **Message Broker**: RabbitMQ 3
- **Event Streaming**: Apache Kafka (Confluent)
- **API Gateway**: Nginx
- **Frontend**: Vanilla JS, HTML5, CSS3
- **Containerization**: Docker, Docker Compose

## 🚀 Quick Start

### Prerequisites

- Docker Desktop (or Docker Engine + Docker Compose)
- Git

### Running the Application

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd microservices-ecommerce
   ```

2. **Start all services**
   ```bash
   docker-compose up -d
   ```

3. **Wait for services to initialize** (first run may take 2-3 minutes)
   ```bash
   docker-compose logs -f
   ```

4. **Access the application**
   - Web App: http://localhost:3000
   - API Gateway: http://localhost
   - RabbitMQ Management: http://localhost:15672 (admin/rabbitmq_secret)

### Stopping the Application

```bash
docker-compose down
```

To also remove volumes (database data):
```bash
docker-compose down -v
```

## 📚 API Endpoints

### Authentication
```
POST /api/auth/register  - Register new user
POST /api/auth/login     - User login
POST /api/auth/refresh   - Refresh access token
POST /api/auth/logout    - Logout (requires auth)
```

### Users
```
GET  /api/users/me       - Get current user profile
PUT  /api/users/me       - Update profile
GET  /api/users          - List all users (admin only)
```

### Products
```
GET    /api/products            - List products
GET    /api/products/:id        - Get product details
POST   /api/products            - Create product (admin)
PUT    /api/products/:id        - Update product (admin)
DELETE /api/products/:id        - Delete product (admin)
```

### Orders
```
GET  /api/orders         - List user's orders
GET  /api/orders/:id     - Get order details
POST /api/orders         - Create order
POST /api/orders/:id/cancel - Cancel order
```

### Serverless Functions
```
GET  /api/functions              - List available functions
GET  /api/functions/:id          - Get function details
POST /api/functions/:id/invoke   - Invoke function
POST /api/functions              - Create custom function
```

### WebSocket
```
ws://localhost/ws - WebSocket connection for notifications
```

## 📂 Project Structure

```
├── docker-compose.yml       # Container orchestration
├── init-db.sql             # Database initialization
├── nginx/                  # API Gateway configuration
│   ├── Dockerfile
│   └── nginx.conf
├── services/
│   ├── user-service/       # Authentication service
│   ├── product-service/    # Product catalog service
│   ├── order-service/      # Order management service
│   ├── notification-service/ # Real-time notifications
│   └── faas-service/       # Serverless functions
├── frontend/
│   ├── shell/              # Main application shell
│   ├── auth-mfe/           # Auth micro frontend
│   ├── products-mfe/       # Products micro frontend
│   └── orders-mfe/         # Orders micro frontend
└── docs/
    ├── ARCHITECTURE.md     # C4 model & UML diagrams
    └── TUTORIAL_SECURING_REST_API.md  # JWT Auth tutorial
```

## 🔧 Configuration

### Environment Variables

Services are configured via environment variables in `docker-compose.yml`:

| Variable | Description | Default |
|----------|-------------|---------|
| DATABASE_URL | PostgreSQL connection string | Set in compose |
| JWT_SECRET | JWT signing secret | Change in production! |
| RABBITMQ_URL | RabbitMQ connection URL | Set in compose |
| KAFKA_BROKERS | Kafka broker addresses | Set in compose |
| REDIS_URL | Redis connection URL | Set in compose |

### Scaling Services

To scale a service:
```bash
docker-compose up -d --scale user-service=3 --scale product-service=3
```

## 📖 Documentation

- [Architecture Documentation](docs/ARCHITECTURE.md) - C4 models, UML diagrams
- [JWT Authentication Tutorial](docs/TUTORIAL_SECURING_REST_API.md) - Complete auth guide

## 🧪 Testing the System

### Test User Registration
```bash
curl -X POST http://localhost/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "email": "test@example.com",
    "password": "Password123",
    "firstName": "Test",
    "lastName": "User"
  }'
```

### Test Login
```bash
curl -X POST http://localhost/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "test@example.com",
    "password": "Password123"
  }'
```

### Test Protected Route
```bash
curl http://localhost/api/users/me \
  -H "Authorization: Bearer <access_token>"
```

### Test FaaS
```bash
curl -X POST http://localhost/api/functions/calculate-discount/invoke \
  -H "Content-Type: application/json" \
  -d '{
    "orderTotal": 100,
    "customerTier": "gold"
  }'
```

## 📋 Health Checks

Check service health:
```bash
curl http://localhost/api/users/health
curl http://localhost/api/products/health
curl http://localhost/api/orders/health
curl http://localhost/api/notifications/stats
curl http://localhost/api/functions/health
```

## 🔒 Security Considerations

For production deployment:

1. Change all default passwords and secrets
2. Enable HTTPS (SSL/TLS)
3. Use proper secret management (AWS Secrets Manager, Vault)
4. Enable authentication for RabbitMQ management
5. Configure Kafka authentication (SASL/SSL)
6. Set up proper network policies
7. Implement request logging and monitoring

## 📄 License

MIT License - feel free to use this for learning and development.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit issues and pull requests.

