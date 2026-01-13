# Tutorial: Securing a REST API with JWT Authentication

## Introduction

This tutorial demonstrates how to implement secure authentication for REST APIs using JSON Web Tokens (JWT) in a microservices architecture. We'll cover the complete authentication flow including registration, login, token refresh, logout, and inter-service token verification.

The code examples are from a working implementation available in this repository.

---

## Table of Contents

1. [Overview of JWT Authentication](#1-overview-of-jwt-authentication)
2. [Setting Up the Authentication Service](#2-setting-up-the-authentication-service)
3. [Implementing Token Generation](#3-implementing-token-generation)
4. [Protecting API Endpoints](#4-protecting-api-endpoints)
5. [Token Refresh Strategy](#5-token-refresh-strategy)
6. [Inter-Service Authentication](#6-inter-service-authentication)
7. [Security Best Practices](#7-security-best-practices)

---

## 1. Overview of JWT Authentication

### What is JWT?

JSON Web Token (JWT) is an open standard (RFC 7519) for securely transmitting information between parties as a JSON object. JWTs are commonly used for authentication because they:

- Are self-contained (carry all necessary information)
- Can be verified without database lookups
- Enable stateless authentication
- Work well in distributed/microservices architectures

### JWT Structure

A JWT consists of three parts separated by dots:

```
header.payload.signature
```

**Header**: Contains the token type and signing algorithm
```json
{
  "alg": "HS256",
  "typ": "JWT"
}
```

**Payload**: Contains claims (user data)
```json
{
  "userId": 1,
  "email": "user@example.com",
  "role": "user",
  "iat": 1609459200,
  "exp": 1609460100
}
```

**Signature**: Ensures token integrity
```
HMACSHA256(base64UrlEncode(header) + "." + base64UrlEncode(payload), secret)
```

### Authentication Flow

```
┌─────────┐          ┌─────────────┐          ┌──────────┐
│ Client  │          │ API Gateway │          │ Service  │
└────┬────┘          └──────┬──────┘          └────┬─────┘
     │                      │                      │
     │  POST /auth/login    │                      │
     │─────────────────────>│                      │
     │                      │  Forward request     │
     │                      │─────────────────────>│
     │                      │                      │
     │                      │  Access + Refresh    │
     │                      │<─────────────────────│
     │  Tokens returned     │                      │
     │<─────────────────────│                      │
     │                      │                      │
     │  GET /api/resource   │                      │
     │  Authorization:      │                      │
     │  Bearer <token>      │                      │
     │─────────────────────>│                      │
     │                      │  Verify & Forward    │
     │                      │─────────────────────>│
     │                      │                      │
     │  Resource data       │                      │
     │<─────────────────────│<─────────────────────│
```

---

## 2. Setting Up the Authentication Service

### Required Dependencies

```json
{
  "dependencies": {
    "express": "^4.18.2",
    "bcryptjs": "^2.4.3",
    "jsonwebtoken": "^9.0.2",
    "pg": "^8.11.3",
    "ioredis": "^5.3.2",
    "express-validator": "^7.0.1",
    "helmet": "^7.1.0"
  }
}
```

### Configuration

Define your JWT configuration with security in mind:

```javascript
// Configuration constants
const JWT_SECRET = process.env.JWT_SECRET || 'your-super-secret-jwt-key';
const JWT_EXPIRES_IN = '15m';           // Short-lived access tokens
const REFRESH_TOKEN_EXPIRES_IN = '7d';  // Longer-lived refresh tokens

// IMPORTANT: Never hardcode secrets in production!
// Use environment variables or a secrets manager
```

### Database Schema

Create the necessary tables for user management:

```sql
-- Users table
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    email VARCHAR(255) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    role VARCHAR(50) DEFAULT 'user',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Refresh tokens table (for token rotation)
CREATE TABLE refresh_tokens (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
    token VARCHAR(500) NOT NULL,
    expires_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for faster email lookups
CREATE INDEX idx_users_email ON users(email);
```

---

## 3. Implementing Token Generation

### User Registration

Securely hash passwords before storing:

```javascript
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');

app.post('/api/auth/register', async (req, res) => {
  const { email, password, firstName, lastName } = req.body;

  // Check if user already exists
  const existingUser = await pool.query(
    'SELECT id FROM users WHERE email = $1',
    [email]
  );

  if (existingUser.rows.length > 0) {
    return res.status(409).json({ error: 'User already exists' });
  }

  // Hash password with bcrypt (cost factor 12)
  const salt = await bcrypt.genSalt(12);
  const passwordHash = await bcrypt.hash(password, salt);

  // Create user
  const result = await pool.query(
    `INSERT INTO users (email, password_hash, first_name, last_name)
     VALUES ($1, $2, $3, $4)
     RETURNING id, email, first_name, last_name, role`,
    [email, passwordHash, firstName, lastName]
  );

  const user = result.rows[0];
  const tokens = generateTokens(user);

  // Store refresh token in database
  const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);
  await pool.query(
    'INSERT INTO refresh_tokens (user_id, token, expires_at) VALUES ($1, $2, $3)',
    [user.id, tokens.refreshToken, expiresAt]
  );

  res.status(201).json({
    user: {
      id: user.id,
      email: user.email,
      firstName: user.first_name,
      lastName: user.last_name,
      role: user.role
    },
    ...tokens
  });
});
```

### Token Generation Function

Generate both access and refresh tokens:

```javascript
const generateTokens = (user) => {
  // Access token - short-lived, contains user info
  const accessToken = jwt.sign(
    { 
      userId: user.id, 
      email: user.email, 
      role: user.role 
    },
    JWT_SECRET,
    { expiresIn: JWT_EXPIRES_IN }
  );

  // Refresh token - longer-lived, minimal payload
  const refreshToken = jwt.sign(
    { 
      userId: user.id, 
      type: 'refresh' 
    },
    JWT_SECRET,
    { expiresIn: REFRESH_TOKEN_EXPIRES_IN }
  );

  return { accessToken, refreshToken };
};
```

### User Login

Verify credentials and issue tokens:

```javascript
app.post('/api/auth/login', async (req, res) => {
  const { email, password } = req.body;

  // Find user by email
  const result = await pool.query(
    'SELECT * FROM users WHERE email = $1',
    [email]
  );

  if (result.rows.length === 0) {
    return res.status(401).json({ error: 'Invalid credentials' });
  }

  const user = result.rows[0];

  // Verify password using bcrypt
  const validPassword = await bcrypt.compare(password, user.password_hash);
  if (!validPassword) {
    return res.status(401).json({ error: 'Invalid credentials' });
  }

  // Generate tokens
  const tokens = generateTokens(user);

  // Store refresh token
  const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);
  await pool.query(
    'INSERT INTO refresh_tokens (user_id, token, expires_at) VALUES ($1, $2, $3)',
    [user.id, tokens.refreshToken, expiresAt]
  );

  // Optional: Cache session in Redis for faster validation
  if (redis) {
    await redis.setex(
      `session:${user.id}`,
      900, // 15 minutes TTL
      JSON.stringify({ userId: user.id, email: user.email, role: user.role })
    );
  }

  res.json({
    user: {
      id: user.id,
      email: user.email,
      firstName: user.first_name,
      lastName: user.last_name,
      role: user.role
    },
    ...tokens
  });
});
```

---

## 4. Protecting API Endpoints

### Authentication Middleware

Create middleware to verify tokens on protected routes:

```javascript
const authenticateToken = async (req, res, next) => {
  // Extract token from Authorization header
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1]; // "Bearer <token>"

  if (!token) {
    return res.status(401).json({ error: 'Access token required' });
  }

  // Check if token is blacklisted (for logout support)
  if (redis) {
    const isBlacklisted = await redis.get(`blacklist:${token}`);
    if (isBlacklisted) {
      return res.status(401).json({ error: 'Token has been revoked' });
    }
  }

  try {
    // Verify token signature and expiration
    const decoded = jwt.verify(token, JWT_SECRET);
    req.user = decoded; // Attach user info to request
    next();
  } catch (error) {
    if (error.name === 'TokenExpiredError') {
      return res.status(401).json({ error: 'Token expired' });
    }
    return res.status(403).json({ error: 'Invalid token' });
  }
};
```

### Role-Based Access Control

Implement authorization for different user roles:

```javascript
const requireRole = (...roles) => {
  return (req, res, next) => {
    if (!roles.includes(req.user.role)) {
      return res.status(403).json({ error: 'Insufficient permissions' });
    }
    next();
  };
};

// Usage example: Admin-only route
app.get('/api/users', 
  authenticateToken, 
  requireRole('admin'), 
  async (req, res) => {
    // Only admins can access this
    const users = await pool.query('SELECT * FROM users');
    res.json(users.rows);
  }
);
```

### Protecting Routes

Apply middleware to secure endpoints:

```javascript
// Public route - no authentication required
app.get('/api/products', async (req, res) => {
  const products = await pool.query('SELECT * FROM products');
  res.json(products.rows);
});

// Protected route - requires valid token
app.get('/api/users/me', authenticateToken, async (req, res) => {
  const user = await pool.query(
    'SELECT id, email, first_name, last_name FROM users WHERE id = $1',
    [req.user.userId]
  );
  res.json(user.rows[0]);
});

// Admin-only route
app.delete('/api/products/:id', 
  authenticateToken, 
  requireRole('admin'), 
  async (req, res) => {
    await pool.query('DELETE FROM products WHERE id = $1', [req.params.id]);
    res.json({ message: 'Product deleted' });
  }
);
```

---

## 5. Token Refresh Strategy

### Why Token Refresh?

- Access tokens should be short-lived (5-15 minutes) for security
- Users shouldn't have to login frequently
- Refresh tokens allow silent renewal of access tokens

### Implementing Token Refresh

```javascript
app.post('/api/auth/refresh', async (req, res) => {
  const { refreshToken } = req.body;

  if (!refreshToken) {
    return res.status(400).json({ error: 'Refresh token required' });
  }

  try {
    // Verify refresh token
    const decoded = jwt.verify(refreshToken, JWT_SECRET);
    
    // Ensure it's a refresh token (not an access token)
    if (decoded.type !== 'refresh') {
      return res.status(401).json({ error: 'Invalid token type' });
    }

    // Check if token exists in database (prevents reuse of old tokens)
    const tokenResult = await pool.query(
      'SELECT * FROM refresh_tokens WHERE token = $1 AND expires_at > NOW()',
      [refreshToken]
    );

    if (tokenResult.rows.length === 0) {
      return res.status(401).json({ error: 'Invalid or expired refresh token' });
    }

    // Get user data
    const userResult = await pool.query(
      'SELECT * FROM users WHERE id = $1',
      [decoded.userId]
    );

    const user = userResult.rows[0];
    
    // Generate new token pair
    const tokens = generateTokens(user);

    // Implement token rotation: delete old, create new
    await pool.query('DELETE FROM refresh_tokens WHERE token = $1', [refreshToken]);
    
    const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);
    await pool.query(
      'INSERT INTO refresh_tokens (user_id, token, expires_at) VALUES ($1, $2, $3)',
      [user.id, tokens.refreshToken, expiresAt]
    );

    res.json(tokens);
  } catch (error) {
    return res.status(401).json({ error: 'Invalid refresh token' });
  }
});
```

### Client-Side Token Refresh

Handle automatic token refresh in the frontend:

```javascript
// API client with automatic token refresh
const api = {
  async request(endpoint, options = {}) {
    const response = await fetch(endpoint, {
      ...options,
      headers: {
        'Authorization': `Bearer ${getAccessToken()}`,
        ...options.headers
      }
    });

    // If unauthorized, try to refresh token
    if (response.status === 401) {
      const refreshed = await this.refreshToken();
      if (refreshed) {
        // Retry original request with new token
        return fetch(endpoint, {
          ...options,
          headers: {
            'Authorization': `Bearer ${getAccessToken()}`,
            ...options.headers
          }
        });
      }
      // Refresh failed, redirect to login
      window.location.href = '/login';
    }

    return response;
  },

  async refreshToken() {
    const response = await fetch('/api/auth/refresh', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken: getRefreshToken() })
    });

    if (response.ok) {
      const { accessToken, refreshToken } = await response.json();
      saveTokens(accessToken, refreshToken);
      return true;
    }
    return false;
  }
};
```

---

## 6. Inter-Service Authentication

In a microservices architecture, services need to verify tokens from other services.

### Token Verification Endpoint

Create an endpoint for other services to verify tokens:

```javascript
// User Service: Token verification endpoint
app.post('/api/users/verify-token', async (req, res) => {
  const { token } = req.body;

  if (!token) {
    return res.json({ valid: false, error: 'Token required' });
  }

  // Check if token is blacklisted
  if (redis) {
    const isBlacklisted = await redis.get(`blacklist:${token}`);
    if (isBlacklisted) {
      return res.json({ valid: false, error: 'Token revoked' });
    }
  }

  try {
    const decoded = jwt.verify(token, JWT_SECRET);
    res.json({ valid: true, user: decoded });
  } catch (error) {
    res.json({ valid: false, error: error.message });
  }
});
```

### Using Token Verification in Other Services

```javascript
// Product Service: Verify tokens with User Service
const authenticateToken = async (req, res, next) => {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1];

  if (!token) {
    return res.status(401).json({ error: 'Access token required' });
  }

  try {
    // Call User Service to verify token
    const response = await axios.post(
      'http://user-service:3001/api/users/verify-token', 
      { token }
    );
    
    if (!response.data.valid) {
      return res.status(401).json({ error: response.data.error });
    }
    
    req.user = response.data.user;
    next();
  } catch (error) {
    return res.status(401).json({ error: 'Token verification failed' });
  }
};
```

---

## 7. Security Best Practices

### 1. Use Strong Secrets

```javascript
// Generate a strong secret (in terminal)
// node -e "console.log(require('crypto').randomBytes(64).toString('hex'))"

// Store in environment variables, never in code
const JWT_SECRET = process.env.JWT_SECRET;
```

### 2. Implement Token Blacklisting

```javascript
app.post('/api/auth/logout', authenticateToken, async (req, res) => {
  const token = req.headers['authorization'].split(' ')[1];

  // Blacklist the token until it expires
  const decoded = jwt.decode(token);
  const ttl = decoded.exp - Math.floor(Date.now() / 1000);
  
  if (ttl > 0) {
    await redis.setex(`blacklist:${token}`, ttl, '1');
  }

  // Delete all refresh tokens for user
  await pool.query('DELETE FROM refresh_tokens WHERE user_id = $1', 
    [req.user.userId]);

  res.json({ message: 'Logged out successfully' });
});
```

### 3. Secure Password Storage

```javascript
// Use bcrypt with appropriate cost factor
const SALT_ROUNDS = 12; // Adjust based on server capacity

const hashPassword = async (password) => {
  const salt = await bcrypt.genSalt(SALT_ROUNDS);
  return bcrypt.hash(password, salt);
};
```

### 4. Input Validation

```javascript
const { body, validationResult } = require('express-validator');

app.post('/api/auth/register',
  [
    body('email').isEmail().normalizeEmail(),
    body('password')
      .isLength({ min: 8 })
      .matches(/^(?=.*[a-z])(?=.*[A-Z])(?=.*\d)/)
      .withMessage('Password must contain uppercase, lowercase, and number'),
    body('firstName').trim().notEmpty().escape(),
    body('lastName').trim().notEmpty().escape()
  ],
  async (req, res) => {
    const errors = validationResult(req);
    if (!errors.isEmpty()) {
      return res.status(400).json({ errors: errors.array() });
    }
    // ... rest of registration logic
  }
);
```

### 5. Rate Limiting

```javascript
const rateLimit = require('express-rate-limit');

// Limit login attempts
const loginLimiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 5, // 5 attempts per window
  message: { error: 'Too many login attempts, please try again later' }
});

app.post('/api/auth/login', loginLimiter, async (req, res) => {
  // ... login logic
});
```

### 6. Security Headers

```javascript
const helmet = require('helmet');

app.use(helmet()); // Adds various security headers
```

---

## Conclusion

This tutorial covered the essential components of JWT-based authentication:

1. **Token Generation**: Creating secure access and refresh tokens
2. **Password Security**: Using bcrypt for secure password hashing
3. **Route Protection**: Middleware for authentication and authorization
4. **Token Refresh**: Implementing silent token renewal
5. **Inter-Service Auth**: Verifying tokens across microservices
6. **Security Best Practices**: Multiple layers of security

The complete working example is available in this repository. To run it:

```bash
# Clone the repository
git clone <repository-url>

# Start all services
docker-compose up -d

# Access the application
open http://localhost:3000
```

For production deployment, remember to:
- Use HTTPS
- Store secrets securely (AWS Secrets Manager, HashiCorp Vault, etc.)
- Implement proper logging and monitoring
- Regular security audits
- Keep dependencies updated

---

## References

- [RFC 7519 - JSON Web Token (JWT)](https://tools.ietf.org/html/rfc7519)
- [OWASP Authentication Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html)
- [Express.js Security Best Practices](https://expressjs.com/en/advanced/best-practice-security.html)

