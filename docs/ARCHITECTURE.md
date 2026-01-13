# System Architecture Documentation

## C4 Model - Microservices E-Commerce Platform

### Level 1: System Context Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              SYSTEM CONTEXT                                      │
│                                                                                  │
│                           ┌──────────────────┐                                   │
│                           │    Web Browser   │                                   │
│                           │     (Users)      │                                   │
│                           └────────┬─────────┘                                   │
│                                    │                                             │
│                                    │ HTTPS                                       │
│                                    ▼                                             │
│                    ┌───────────────────────────────┐                            │
│                    │                               │                            │
│                    │    MicroShop E-Commerce       │                            │
│                    │        Platform               │                            │
│                    │                               │                            │
│                    │   [Software System]           │                            │
│                    │   Allows customers to browse  │                            │
│                    │   products, place orders,     │                            │
│                    │   and receive notifications   │                            │
│                    │                               │                            │
│                    └───────────────────────────────┘                            │
│                                                                                  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### Level 2: Container Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CONTAINER DIAGRAM                                      │
│                                                                                          │
│    ┌─────────────┐                                                                       │
│    │ Web Browser │                                                                       │
│    └──────┬──────┘                                                                       │
│           │                                                                              │
│           │ HTTP/WebSocket                                                               │
│           ▼                                                                              │
│    ┌──────────────────────────────────────────────────────────────────────────────┐     │
│    │                          NGINX API Gateway                                    │     │
│    │                      [Load Balancer / Reverse Proxy]                          │     │
│    │              Handles routing, load balancing, SSL termination                 │     │
│    └───────┬─────────────┬─────────────┬─────────────┬─────────────┬──────────────┘     │
│            │             │             │             │             │                     │
│            ▼             ▼             ▼             ▼             ▼                     │
│    ┌───────────┐  ┌───────────┐ ┌───────────┐ ┌───────────┐ ┌───────────┐              │
│    │   User    │  │  Product  │ │   Order   │ │Notification│ │   FaaS    │              │
│    │  Service  │  │  Service  │ │  Service  │ │  Service   │ │  Service  │              │
│    │ [Node.js] │  │ [Node.js] │ │ [Node.js] │ │ [Node.js]  │ │ [Node.js] │              │
│    └─────┬─────┘  └─────┬─────┘ └─────┬─────┘ └─────┬──────┘ └─────┬─────┘              │
│          │              │             │             │              │                     │
│          │              │             │             │              │                     │
│    ┌─────┴──────────────┴─────────────┴─────────────┴──────────────┴─────┐              │
│    │                                                                      │              │
│    │                         PostgreSQL Database                          │              │
│    │                           [Data Store]                               │              │
│    │                                                                      │              │
│    └──────────────────────────────────────────────────────────────────────┘              │
│                                                                                          │
│    ┌───────────────────────────────────────────────────────────────────────┐            │
│    │                     MESSAGE & EVENT INFRASTRUCTURE                     │            │
│    │                                                                        │            │
│    │    ┌─────────────┐      ┌─────────────┐      ┌─────────────┐          │            │
│    │    │  RabbitMQ   │      │   Apache    │      │    Redis    │          │            │
│    │    │  [Message   │      │   Kafka     │      │  [Cache &   │          │            │
│    │    │   Broker]   │      │  [Event     │      │   Pub/Sub]  │          │            │
│    │    │             │      │  Streaming] │      │             │          │            │
│    │    └─────────────┘      └─────────────┘      └─────────────┘          │            │
│    │                                                                        │            │
│    └────────────────────────────────────────────────────────────────────────┘            │
│                                                                                          │
│    ┌────────────────────────────────────────────────────────────────────────┐           │
│    │                         MICRO FRONTENDS                                 │           │
│    │                                                                         │           │
│    │    ┌────────────┐    ┌────────────┐    ┌────────────┐                  │           │
│    │    │   Shell    │    │   Auth     │    │  Products  │                  │           │
│    │    │    App     │    │    MFE     │    │    MFE     │                  │           │
│    │    │ [Host App] │    │ [Module]   │    │  [Module]  │                  │           │
│    │    └────────────┘    └────────────┘    └────────────┘                  │           │
│    │                                                                         │           │
│    └─────────────────────────────────────────────────────────────────────────┘           │
│                                                                                          │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

### Level 3: Component Diagram (User Service)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        USER SERVICE COMPONENTS                               │
│                                                                              │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                        Express Application                           │   │
│   │                                                                      │   │
│   │   ┌────────────────┐    ┌────────────────┐    ┌────────────────┐   │   │
│   │   │   Auth         │    │   User         │    │   Token        │   │   │
│   │   │   Controller   │    │   Controller   │    │   Verification │   │   │
│   │   │                │    │                │    │   Endpoint     │   │   │
│   │   │ - Register     │    │ - Get Profile  │    │                │   │   │
│   │   │ - Login        │    │ - Update       │    │ - Verify JWT   │   │   │
│   │   │ - Logout       │    │ - List Users   │    │   for services │   │   │
│   │   │ - Refresh      │    │   (Admin)      │    │                │   │   │
│   │   └───────┬────────┘    └───────┬────────┘    └───────┬────────┘   │   │
│   │           │                     │                     │            │   │
│   │           └──────────┬──────────┴──────────┬──────────┘            │   │
│   │                      │                     │                       │   │
│   │   ┌──────────────────▼─────────────────────▼──────────────────┐   │   │
│   │   │                  Service Layer                             │   │   │
│   │   │                                                            │   │   │
│   │   │  ┌─────────────┐  ┌─────────────┐  ┌─────────────────┐   │   │   │
│   │   │  │ Auth        │  │ User        │  │ Token           │   │   │   │
│   │   │  │ Service     │  │ Repository  │  │ Manager         │   │   │   │
│   │   │  │             │  │             │  │                 │   │   │   │
│   │   │  │ - Hash      │  │ - CRUD ops  │  │ - Generate JWT  │   │   │   │
│   │   │  │ - Compare   │  │ - Queries   │  │ - Verify JWT    │   │   │   │
│   │   │  │             │  │             │  │ - Refresh       │   │   │   │
│   │   │  └─────────────┘  └─────────────┘  └─────────────────┘   │   │   │
│   │   │                                                            │   │   │
│   │   └────────────────────────────────────────────────────────────┘   │   │
│   │                                                                      │   │
│   │   ┌────────────────────────────────────────────────────────────┐   │   │
│   │   │                 Infrastructure Layer                        │   │   │
│   │   │                                                             │   │   │
│   │   │  ┌────────┐  ┌────────┐  ┌────────┐  ┌────────┐           │   │   │
│   │   │  │ PG     │  │ Redis  │  │ Rabbit │  │ Kafka  │           │   │   │
│   │   │  │ Client │  │ Client │  │ Client │  │ Client │           │   │   │
│   │   │  └────────┘  └────────┘  └────────┘  └────────┘           │   │   │
│   │   │                                                             │   │   │
│   │   └─────────────────────────────────────────────────────────────┘   │   │
│   │                                                                      │   │
│   └──────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Level 4: Code Level (Authentication Flow)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     AUTHENTICATION SEQUENCE DIAGRAM                          │
│                                                                              │
│  Client          API Gateway        User Service       Database    Redis    │
│    │                 │                   │                │          │      │
│    │  POST /login    │                   │                │          │      │
│    │────────────────>│                   │                │          │      │
│    │                 │  Forward Request  │                │          │      │
│    │                 │──────────────────>│                │          │      │
│    │                 │                   │  Query User    │          │      │
│    │                 │                   │───────────────>│          │      │
│    │                 │                   │  User Data     │          │      │
│    │                 │                   │<───────────────│          │      │
│    │                 │                   │                │          │      │
│    │                 │                   │  Verify Password (bcrypt) │      │
│    │                 │                   │                │          │      │
│    │                 │                   │  Generate JWT  │          │      │
│    │                 │                   │                │          │      │
│    │                 │                   │  Cache Session │          │      │
│    │                 │                   │───────────────────────────>│     │
│    │                 │                   │                │          │      │
│    │                 │                   │  Publish Event (Kafka/RabbitMQ)  │
│    │                 │                   │                │          │      │
│    │                 │  JWT + User Data  │                │          │      │
│    │                 │<──────────────────│                │          │      │
│    │  200 OK + Token │                   │                │          │      │
│    │<────────────────│                   │                │          │      │
│    │                 │                   │                │          │      │
└─────────────────────────────────────────────────────────────────────────────┘
```

## UML Diagrams

### Class Diagram - Core Entities

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              CORE ENTITIES CLASS DIAGRAM                                 │
│                                                                                          │
│    ┌────────────────────┐         ┌────────────────────┐                                │
│    │       User         │         │      Product       │                                │
│    ├────────────────────┤         ├────────────────────┤                                │
│    │ - id: number       │         │ - id: number       │                                │
│    │ - email: string    │         │ - name: string     │                                │
│    │ - passwordHash: str│         │ - description: str │                                │
│    │ - firstName: string│         │ - price: decimal   │                                │
│    │ - lastName: string │         │ - stockQuantity:int│                                │
│    │ - role: string     │         │ - category: string │                                │
│    │ - createdAt: Date  │         │ - imageUrl: string │                                │
│    ├────────────────────┤         │ - createdAt: Date  │                                │
│    │ + register()       │         ├────────────────────┤                                │
│    │ + login()          │         │ + create()         │                                │
│    │ + logout()         │         │ + update()         │                                │
│    │ + updateProfile()  │         │ + delete()         │                                │
│    └─────────┬──────────┘         │ + updateStock()    │                                │
│              │                    └─────────┬──────────┘                                │
│              │ 1                            │ 1..*                                       │
│              │                              │                                            │
│              │ places                       │ contains                                   │
│              │                              │                                            │
│              ▼ *                            ▼ *                                          │
│    ┌────────────────────┐         ┌────────────────────┐                                │
│    │       Order        │◄────────│     OrderItem      │                                │
│    ├────────────────────┤  1   *  ├────────────────────┤                                │
│    │ - id: number       │         │ - id: number       │                                │
│    │ - userId: number   │         │ - orderId: number  │                                │
│    │ - status: string   │         │ - productId: number│                                │
│    │ - totalAmount: dec │         │ - quantity: int    │                                │
│    │ - shippingAddr: str│         │ - unitPrice: dec   │                                │
│    │ - createdAt: Date  │         │ - createdAt: Date  │                                │
│    ├────────────────────┤         └────────────────────┘                                │
│    │ + create()         │                                                               │
│    │ + updateStatus()   │                                                               │
│    │ + cancel()         │                                                               │
│    └────────────────────┘                                                               │
│                                                                                          │
│    ┌────────────────────┐         ┌────────────────────┐                                │
│    │    Notification    │         │   RefreshToken     │                                │
│    ├────────────────────┤         ├────────────────────┤                                │
│    │ - id: number       │         │ - id: number       │                                │
│    │ - userId: number   │         │ - userId: number   │                                │
│    │ - type: string     │         │ - token: string    │                                │
│    │ - message: string  │         │ - expiresAt: Date  │                                │
│    │ - read: boolean    │         │ - createdAt: Date  │                                │
│    │ - createdAt: Date  │         └────────────────────┘                                │
│    ├────────────────────┤                                                               │
│    │ + send()           │                                                               │
│    │ + markAsRead()     │                                                               │
│    └────────────────────┘                                                               │
│                                                                                          │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

### Deployment Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                 DEPLOYMENT DIAGRAM                                       │
│                                                                                          │
│    ┌────────────────────────────────────────────────────────────────────────────────┐   │
│    │                              Docker Host / Kubernetes                           │   │
│    │                                                                                 │   │
│    │    ┌─────────────────────────────────────────────────────────────────────┐    │   │
│    │    │                         Frontend Layer                               │    │   │
│    │    │   ┌───────────┐  ┌───────────┐  ┌───────────┐  ┌───────────┐       │    │   │
│    │    │   │ Shell App │  │ Auth MFE  │  │Products MFE│  │Orders MFE │       │    │   │
│    │    │   │  :3000    │  │  (nginx)  │  │  (nginx)   │  │  (nginx)  │       │    │   │
│    │    │   └───────────┘  └───────────┘  └───────────┘  └───────────┘       │    │   │
│    │    └─────────────────────────────────────────────────────────────────────┘    │   │
│    │                                    │                                           │   │
│    │                                    ▼                                           │   │
│    │    ┌─────────────────────────────────────────────────────────────────────┐    │   │
│    │    │                    NGINX Load Balancer :80/:443                      │    │   │
│    │    └─────────────────────────────────────────────────────────────────────┘    │   │
│    │                                    │                                           │   │
│    │         ┌─────────────┬────────────┼────────────┬─────────────┐               │   │
│    │         ▼             ▼            ▼            ▼             ▼               │   │
│    │    ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐          │   │
│    │    │  User    │ │ Product  │ │  Order   │ │  Notify  │ │  FaaS    │          │   │
│    │    │ Service  │ │ Service  │ │ Service  │ │ Service  │ │ Service  │          │   │
│    │    │  :3001   │ │  :3002   │ │  :3003   │ │  :3004   │ │  :3005   │          │   │
│    │    │ (x2)     │ │ (x2)     │ │ (x2)     │ │ (x2)     │ │ (x1)     │          │   │
│    │    └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘          │   │
│    │         │            │            │            │            │                 │   │
│    │         └────────────┴────────────┼────────────┴────────────┘                 │   │
│    │                                   │                                           │   │
│    │    ┌─────────────────────────────────────────────────────────────────────┐    │   │
│    │    │                        Data & Message Layer                          │    │   │
│    │    │                                                                      │    │   │
│    │    │  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐    │    │   │
│    │    │  │ PostgreSQL │  │  RabbitMQ  │  │   Kafka    │  │   Redis    │    │    │   │
│    │    │  │   :5432    │  │   :5672    │  │   :9092    │  │   :6379    │    │    │   │
│    │    │  │            │  │  :15672    │  │            │  │            │    │    │   │
│    │    │  │ (primary)  │  │(management)│  │ (Zookeeper │  │  (cache/   │    │    │   │
│    │    │  │            │  │            │  │   :2181)   │  │   pubsub)  │    │    │   │
│    │    │  └────────────┘  └────────────┘  └────────────┘  └────────────┘    │    │   │
│    │    │                                                                      │    │   │
│    │    └──────────────────────────────────────────────────────────────────────┘    │   │
│    │                                                                                 │   │
│    └─────────────────────────────────────────────────────────────────────────────────┘   │
│                                                                                          │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

### Event Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              EVENT FLOW - ORDER CREATION                                 │
│                                                                                          │
│   ┌────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────────┐   │
│   │ Client │     │  Order   │     │ RabbitMQ │     │  Kafka   │     │ Notification │   │
│   │        │     │ Service  │     │          │     │          │     │   Service    │   │
│   └───┬────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘     └──────┬───────┘   │
│       │               │                │                │                   │           │
│       │ Create Order  │                │                │                   │           │
│       │──────────────>│                │                │                   │           │
│       │               │                │                │                   │           │
│       │               │───┐            │                │                   │           │
│       │               │   │ Validate   │                │                   │           │
│       │               │   │ & Save     │                │                   │           │
│       │               │<──┘            │                │                   │           │
│       │               │                │                │                   │           │
│       │               │ Publish Event  │                │                   │           │
│       │               │───────────────>│                │                   │           │
│       │               │                │                │                   │           │
│       │               │ Publish Event  │                │                   │           │
│       │               │────────────────────────────────>│                   │           │
│       │               │                │                │                   │           │
│       │               │                │  Consume Event │                   │           │
│       │               │                │<───────────────────────────────────│           │
│       │               │                │                │                   │           │
│       │               │                │                │ Consume Event     │           │
│       │               │                │                │<──────────────────│           │
│       │               │                │                │                   │           │
│       │               │                │                │ Process Event     │           │
│       │               │                │                │───────────────────>│          │
│       │               │                │                │                   │           │
│       │               │                │                │                   │──┐        │
│       │               │                │                │                   │  │ Notify │
│       │               │                │                │                   │  │ via WS │
│       │               │                │                │                   │<─┘        │
│       │<══════════════════════════════════════════════════════════════════════│         │
│       │               │       WebSocket Notification (Real-time)            │           │
│       │               │                │                │                   │           │
│       │  Order Created│                │                │                   │           │
│       │<──────────────│                │                │                   │           │
│       │               │                │                │                   │           │
│                                                                                          │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

### Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                  DATA FLOW DIAGRAM                                       │
│                                                                                          │
│                              ┌─────────────────────┐                                    │
│                              │     Web Client      │                                    │
│                              │   (Micro Frontend)  │                                    │
│                              └──────────┬──────────┘                                    │
│                                         │                                               │
│                                         │ REST API / WebSocket                          │
│                                         ▼                                               │
│                              ┌─────────────────────┐                                    │
│                              │    API Gateway      │                                    │
│                              │      (Nginx)        │                                    │
│                              └──────────┬──────────┘                                    │
│                                         │                                               │
│            ┌────────────────────────────┼────────────────────────────┐                 │
│            │                            │                            │                 │
│            ▼                            ▼                            ▼                 │
│    ┌───────────────┐          ┌───────────────┐          ┌───────────────┐            │
│    │ User Service  │          │Product Service│          │ Order Service │            │
│    └───────┬───────┘          └───────┬───────┘          └───────┬───────┘            │
│            │                          │                          │                     │
│            │                          │                          │                     │
│            ▼                          ▼                          ▼                     │
│    ┌─────────────────────────────────────────────────────────────────────┐            │
│    │                          PostgreSQL                                  │            │
│    │                                                                      │            │
│    │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐  │            │
│    │  │  users  │  │products │  │ orders  │  │order_   │  │refresh_ │  │            │
│    │  │         │  │         │  │         │  │ items   │  │ tokens  │  │            │
│    │  └─────────┘  └─────────┘  └─────────┘  └─────────┘  └─────────┘  │            │
│    │                                                                      │            │
│    └──────────────────────────────────────────────────────────────────────┘            │
│                                                                                          │
│            │                          │                          │                     │
│            └──────────────────────────┼──────────────────────────┘                     │
│                                       │                                                │
│                                       ▼                                                │
│                    ┌──────────────────────────────────────┐                           │
│                    │          Event Bus                    │                           │
│                    │   (RabbitMQ + Kafka + Redis Pub/Sub) │                           │
│                    └──────────────────┬───────────────────┘                           │
│                                       │                                                │
│                                       ▼                                                │
│                           ┌───────────────────────┐                                   │
│                           │ Notification Service  │                                   │
│                           │   (WebSocket Server)  │                                   │
│                           └───────────────────────┘                                   │
│                                                                                          │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

## Technology Stack

| Layer | Technology | Purpose |
|-------|------------|---------|
| API Gateway | Nginx | Load balancing, reverse proxy, SSL |
| Backend Services | Node.js + Express | RESTful APIs |
| Database | PostgreSQL | Primary data store |
| Cache | Redis | Session cache, pub/sub for WebSocket |
| Message Broker | RabbitMQ | Async messaging between services |
| Event Streaming | Apache Kafka | Event sourcing, real-time streaming |
| Frontend | Vanilla JS + HTML | Micro frontend shell |
| Containerization | Docker | Service deployment |
| Orchestration | Docker Compose | Multi-container orchestration |

## Security Features

1. **JWT Authentication**: Short-lived access tokens (15 min)
2. **Refresh Tokens**: Long-lived tokens stored in database
3. **Token Blacklisting**: Revoked tokens stored in Redis
4. **Password Hashing**: bcrypt with salt rounds = 12
5. **Rate Limiting**: Nginx + Express rate limiting
6. **CORS**: Configured per-service
7. **Helmet.js**: Security headers
8. **Input Validation**: express-validator

## Scalability Features

1. **Horizontal Scaling**: Multiple service replicas
2. **Load Balancing**: Nginx upstream with least_conn
3. **Stateless Services**: JWT enables stateless auth
4. **Database Connection Pooling**: PG pool management
5. **Redis for Shared State**: Session and WebSocket scaling
6. **Message Queue**: Async processing for better throughput

