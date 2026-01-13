// ===========================================
// MICRO FRONTEND SHELL APPLICATION
// ===========================================

const API_BASE = '/api';
const WS_URL = `ws://${window.location.host}/ws`;

// ===========================================
// STATE MANAGEMENT
// ===========================================

const state = {
    user: null,
    token: null,
    refreshToken: null,
    notifications: [],
    wsConnection: null,
    wsReconnectAttempts: 0
};

// ===========================================
// LOCAL STORAGE
// ===========================================

const storage = {
    get: (key) => {
        try {
            return JSON.parse(localStorage.getItem(key));
        } catch {
            return null;
        }
    },
    set: (key, value) => {
        localStorage.setItem(key, JSON.stringify(value));
    },
    remove: (key) => {
        localStorage.removeItem(key);
    }
};

// ===========================================
// API CLIENT
// ===========================================

const api = {
    async request(endpoint, options = {}) {
        const url = `${API_BASE}${endpoint}`;
        const headers = {
            'Content-Type': 'application/json',
            ...options.headers
        };

        if (state.token) {
            headers['Authorization'] = `Bearer ${state.token}`;
        }

        try {
            const response = await fetch(url, {
                ...options,
                headers
            });

            if (response.status === 401) {
                // Try to refresh token
                const refreshed = await this.refreshToken();
                if (refreshed) {
                    headers['Authorization'] = `Bearer ${state.token}`;
                    return fetch(url, { ...options, headers });
                }
                logout();
                throw new Error('Session expired');
            }

            return response;
        } catch (error) {
            console.error('API Error:', error);
            throw error;
        }
    },

    async refreshToken() {
        if (!state.refreshToken) return false;

        try {
            const response = await fetch(`${API_BASE}/auth/refresh`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ refreshToken: state.refreshToken })
            });

            if (response.ok) {
                const data = await response.json();
                state.token = data.accessToken;
                state.refreshToken = data.refreshToken;
                storage.set('token', data.accessToken);
                storage.set('refreshToken', data.refreshToken);
                return true;
            }
        } catch (error) {
            console.error('Token refresh failed:', error);
        }
        return false;
    },

    get: (endpoint) => api.request(endpoint),
    
    post: (endpoint, body) => api.request(endpoint, {
        method: 'POST',
        body: JSON.stringify(body)
    }),
    
    put: (endpoint, body) => api.request(endpoint, {
        method: 'PUT',
        body: JSON.stringify(body)
    }),
    
    delete: (endpoint) => api.request(endpoint, { method: 'DELETE' })
};

// ===========================================
// WEBSOCKET CONNECTION
// ===========================================

function initWebSocket() {
    if (state.wsConnection && state.wsConnection.readyState === WebSocket.OPEN) {
        return;
    }

    try {
        state.wsConnection = new WebSocket(WS_URL);

        state.wsConnection.onopen = () => {
            console.log('WebSocket connected');
            state.wsReconnectAttempts = 0;

            // Authenticate if logged in
            if (state.user) {
                state.wsConnection.send(JSON.stringify({
                    type: 'AUTH',
                    userId: state.user.id
                }));
            }
        };

        state.wsConnection.onmessage = (event) => {
            try {
                const message = JSON.parse(event.data);
                handleWebSocketMessage(message);
            } catch (error) {
                console.error('WebSocket message error:', error);
            }
        };

        state.wsConnection.onclose = () => {
            console.log('WebSocket disconnected');
            // Attempt to reconnect
            if (state.wsReconnectAttempts < 5) {
                state.wsReconnectAttempts++;
                setTimeout(initWebSocket, 3000 * state.wsReconnectAttempts);
            }
        };

        state.wsConnection.onerror = (error) => {
            console.error('WebSocket error:', error);
        };
    } catch (error) {
        console.error('Failed to initialize WebSocket:', error);
    }
}

function handleWebSocketMessage(message) {
    console.log('WebSocket message:', message);

    switch (message.type) {
        case 'CONNECTED':
            console.log('Connected to notification service:', message.instance);
            break;

        case 'AUTH_SUCCESS':
            console.log('WebSocket authenticated');
            showToast('Connected to real-time notifications', 'success');
            break;

        case 'ORDER_CREATED':
        case 'ORDER_STATUS_UPDATED':
        case 'ORDER_CANCELLED':
        case 'PRODUCT_CREATED':
        case 'PRODUCT_UPDATED':
        case 'USER_REGISTERED':
        case 'USER_LOGIN':
            addNotification(message);
            showToast(message.message, 'success');
            break;

        default:
            console.log('Unknown message type:', message.type);
    }
}

// ===========================================
// NOTIFICATIONS
// ===========================================

function addNotification(notification) {
    state.notifications.unshift({
        ...notification,
        receivedAt: new Date().toISOString()
    });

    // Keep only last 50 notifications
    if (state.notifications.length > 50) {
        state.notifications = state.notifications.slice(0, 50);
    }

    updateNotificationUI();
}

function updateNotificationUI() {
    const countEl = document.getElementById('notification-count');
    const listEl = document.getElementById('notifications-list');

    countEl.textContent = state.notifications.length;

    if (state.notifications.length === 0) {
        listEl.innerHTML = `
            <div class="notification-item" style="text-align: center; color: var(--text-muted);">
                No notifications yet
            </div>
        `;
        return;
    }

    listEl.innerHTML = state.notifications.map(n => `
        <div class="notification-item">
            <div class="notification-type">${n.type.replace(/_/g, ' ')}</div>
            <div class="notification-message">${n.message}</div>
            <div class="notification-time">${formatTime(n.timestamp || n.receivedAt)}</div>
        </div>
    `).join('');
}

function toggleNotifications() {
    const panel = document.getElementById('notifications-panel');
    panel.classList.toggle('show');
}

function clearNotifications() {
    state.notifications = [];
    updateNotificationUI();
    toggleNotifications();
}

// ===========================================
// TOAST NOTIFICATIONS
// ===========================================

function showToast(message, type = 'info') {
    const container = document.getElementById('toast-container');
    const toast = document.createElement('div');
    toast.className = `toast ${type}`;
    toast.innerHTML = `
        <span>${getToastIcon(type)}</span>
        <span>${message}</span>
    `;
    container.appendChild(toast);

    setTimeout(() => {
        toast.style.animation = 'toastIn 0.3s ease-out reverse';
        setTimeout(() => toast.remove(), 300);
    }, 4000);
}

function getToastIcon(type) {
    const icons = {
        success: '✓',
        error: '✕',
        warning: '⚠',
        info: 'ℹ'
    };
    return icons[type] || icons.info;
}

// ===========================================
// AUTHENTICATION
// ===========================================

async function login(email, password) {
    try {
        const response = await fetch(`${API_BASE}/auth/login`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ email, password })
        });

        if (!response.ok) {
            const error = await response.json();
            throw new Error(error.error || 'Login failed');
        }

        const data = await response.json();
        state.user = data.user;
        state.token = data.accessToken;
        state.refreshToken = data.refreshToken;

        storage.set('user', data.user);
        storage.set('token', data.accessToken);
        storage.set('refreshToken', data.refreshToken);

        updateUserUI();
        initWebSocket();
        showToast('Welcome back, ' + data.user.firstName + '!', 'success');
        navigate('/');

        return data;
    } catch (error) {
        showToast(error.message, 'error');
        throw error;
    }
}

async function register(userData) {
    try {
        const response = await fetch(`${API_BASE}/auth/register`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(userData)
        });

        if (!response.ok) {
            const error = await response.json();
            throw new Error(error.error || error.errors?.[0]?.msg || 'Registration failed');
        }

        const data = await response.json();
        state.user = data.user;
        state.token = data.accessToken;
        state.refreshToken = data.refreshToken;

        storage.set('user', data.user);
        storage.set('token', data.accessToken);
        storage.set('refreshToken', data.refreshToken);

        updateUserUI();
        initWebSocket();
        showToast('Welcome to MicroShop, ' + data.user.firstName + '!', 'success');
        navigate('/');

        return data;
    } catch (error) {
        showToast(error.message, 'error');
        throw error;
    }
}

async function logout() {
    try {
        if (state.token) {
            await api.post('/auth/logout', {});
        }
    } catch (error) {
        console.error('Logout error:', error);
    }

    state.user = null;
    state.token = null;
    state.refreshToken = null;

    storage.remove('user');
    storage.remove('token');
    storage.remove('refreshToken');

    if (state.wsConnection) {
        state.wsConnection.close();
    }

    updateUserUI();
    showToast('Logged out successfully', 'success');
    navigate('/');
}

function updateUserUI() {
    const nameEl = document.getElementById('user-name');
    const roleEl = document.getElementById('user-role');
    const avatarEl = document.getElementById('user-avatar');
    const adminLink = document.querySelector('.admin-only');

    if (state.user) {
        nameEl.textContent = state.user.firstName + ' ' + state.user.lastName;
        roleEl.textContent = state.user.role;
        avatarEl.textContent = state.user.firstName[0] + state.user.lastName[0];
        
        // Show admin link for admin users
        if (adminLink) {
            adminLink.style.display = state.user.role === 'admin' ? 'block' : 'none';
        }
    } else {
        nameEl.textContent = 'Guest';
        roleEl.textContent = 'Not logged in';
        avatarEl.textContent = '?';
        
        // Hide admin link
        if (adminLink) {
            adminLink.style.display = 'none';
        }
    }
}

function toggleUserMenu() {
    if (state.user) {
        if (confirm('Do you want to logout?')) {
            logout();
        }
    } else {
        navigate('/login');
    }
}

// ===========================================
// ROUTER
// ===========================================

const routes = {
    '/': renderHome,
    '/login': renderLogin,
    '/register': renderRegister,
    '/products': renderProducts,
    '/products/:id': renderProductDetail,
    '/orders': renderOrders,
    '/orders/:id': renderOrderDetail,
    '/functions': renderFunctions,
    '/admin': renderAdminDashboard,
    '/admin/products': renderAdminProducts,
    '/admin/products/new': renderAdminProductForm,
    '/admin/products/:id/edit': renderAdminProductEdit,
    '/admin/orders': renderAdminOrders
};

function navigate(path) {
    window.location.hash = path;
}

function getRoute() {
    const hash = window.location.hash.slice(1) || '/';
    return hash;
}

function matchRoute(path) {
    for (const [pattern, handler] of Object.entries(routes)) {
        const paramNames = [];
        const regexPattern = pattern.replace(/:(\w+)/g, (_, name) => {
            paramNames.push(name);
            return '([^/]+)';
        });
        
        const regex = new RegExp(`^${regexPattern}$`);
        const match = path.match(regex);
        
        if (match) {
            const params = {};
            paramNames.forEach((name, index) => {
                params[name] = match[index + 1];
            });
            return { handler, params };
        }
    }
    return null;
}

async function router() {
    const path = getRoute();
    const container = document.getElementById('mfe-container');

    // Update active nav link
    document.querySelectorAll('.nav-link').forEach(link => {
        link.classList.remove('active');
        const route = link.getAttribute('data-route');
        if (path === '/' && route === 'home') link.classList.add('active');
        else if (path.startsWith('/' + route)) link.classList.add('active');
    });

    // Show loading
    container.innerHTML = `
        <div class="loading">
            <div class="spinner"></div>
            <span style="color: var(--text-secondary)">Loading...</span>
        </div>
    `;

    const matched = matchRoute(path);
    if (matched) {
        try {
            await matched.handler(container, matched.params);
        } catch (error) {
            console.error('Route error:', error);
            container.innerHTML = `
                <div class="card" style="text-align: center; padding: 3rem;">
                    <h2>Something went wrong</h2>
                    <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                    <button class="btn btn-primary" onclick="navigate('/')">Go Home</button>
                </div>
            `;
        }
    } else {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>404 - Page Not Found</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">The page you're looking for doesn't exist.</p>
                <button class="btn btn-primary" onclick="navigate('/')">Go Home</button>
            </div>
        `;
    }
}

// ===========================================
// PAGE RENDERERS (Micro Frontends)
// ===========================================

function renderHome(container) {
    container.innerHTML = `
        <div style="margin-bottom: 2rem;">
            <h1 style="font-size: 2.5rem; font-weight: 700; margin-bottom: 0.5rem;">
                Welcome to MicroShop
            </h1>
            <p style="color: var(--text-secondary); font-size: 1.1rem;">
                A modern e-commerce platform built with microservices architecture
            </p>
        </div>

        <div class="grid grid-4" style="margin-bottom: 2rem;">
            <div class="card">
                <div style="display: flex; align-items: center; gap: 1rem; margin-bottom: 1rem;">
                    <div style="width: 48px; height: 48px; background: linear-gradient(135deg, #6366f1, #818cf8); border-radius: 12px; display: flex; align-items: center; justify-content: center; font-size: 1.25rem;">🔐</div>
                    <div>
                        <div style="font-weight: 600;">Secure Auth</div>
                        <div style="font-size: 0.8rem; color: var(--text-muted);">JWT + Refresh Tokens</div>
                    </div>
                </div>
                <p style="font-size: 0.875rem; color: var(--text-secondary);">User authentication with secure JWT tokens and automatic refresh.</p>
            </div>

            <div class="card">
                <div style="display: flex; align-items: center; gap: 1rem; margin-bottom: 1rem;">
                    <div style="width: 48px; height: 48px; background: linear-gradient(135deg, #10b981, #34d399); border-radius: 12px; display: flex; align-items: center; justify-content: center; font-size: 1.25rem;">⚖️</div>
                    <div>
                        <div style="font-weight: 600;">Load Balanced</div>
                        <div style="font-size: 0.8rem; color: var(--text-muted);">Nginx Gateway</div>
                    </div>
                </div>
                <p style="font-size: 0.875rem; color: var(--text-secondary);">Traffic distributed across multiple service instances.</p>
            </div>

            <div class="card">
                <div style="display: flex; align-items: center; gap: 1rem; margin-bottom: 1rem;">
                    <div style="width: 48px; height: 48px; background: linear-gradient(135deg, #f59e0b, #fbbf24); border-radius: 12px; display: flex; align-items: center; justify-content: center; font-size: 1.25rem;">📨</div>
                    <div>
                        <div style="font-weight: 600;">Message Queue</div>
                        <div style="font-size: 0.8rem; color: var(--text-muted);">RabbitMQ</div>
                    </div>
                </div>
                <p style="font-size: 0.875rem; color: var(--text-secondary);">Async communication between services via message broker.</p>
            </div>

            <div class="card">
                <div style="display: flex; align-items: center; gap: 1rem; margin-bottom: 1rem;">
                    <div style="width: 48px; height: 48px; background: linear-gradient(135deg, #ef4444, #f87171); border-radius: 12px; display: flex; align-items: center; justify-content: center; font-size: 1.25rem;">⚡</div>
                    <div>
                        <div style="font-weight: 600;">Event Streaming</div>
                        <div style="font-size: 0.8rem; color: var(--text-muted);">Apache Kafka</div>
                    </div>
                </div>
                <p style="font-size: 0.875rem; color: var(--text-secondary);">Real-time event streaming for system-wide updates.</p>
            </div>
        </div>

        <div class="grid grid-2">
            <div class="card">
                <h3 style="margin-bottom: 1rem;">🏗️ Architecture Overview</h3>
                <ul style="list-style: none; display: flex; flex-direction: column; gap: 0.75rem;">
                    <li style="display: flex; align-items: center; gap: 0.75rem;">
                        <span class="status status-success"><span class="status-dot"></span>Active</span>
                        <span>User Service - Authentication & Authorization</span>
                    </li>
                    <li style="display: flex; align-items: center; gap: 0.75rem;">
                        <span class="status status-success"><span class="status-dot"></span>Active</span>
                        <span>Product Service - Catalog Management</span>
                    </li>
                    <li style="display: flex; align-items: center; gap: 0.75rem;">
                        <span class="status status-success"><span class="status-dot"></span>Active</span>
                        <span>Order Service - Order Processing</span>
                    </li>
                    <li style="display: flex; align-items: center; gap: 0.75rem;">
                        <span class="status status-success"><span class="status-dot"></span>Active</span>
                        <span>Notification Service - WebSocket + Events</span>
                    </li>
                    <li style="display: flex; align-items: center; gap: 0.75rem;">
                        <span class="status status-success"><span class="status-dot"></span>Active</span>
                        <span>FaaS Service - Serverless Functions</span>
                    </li>
                </ul>
            </div>

            <div class="card">
                <h3 style="margin-bottom: 1rem;">🚀 Quick Actions</h3>
                <div style="display: flex; flex-direction: column; gap: 0.75rem;">
                    ${state.user ? `
                        <button class="btn btn-primary" onclick="navigate('/products')" style="width: 100%; justify-content: center;">
                            Browse Products
                        </button>
                        <button class="btn btn-secondary" onclick="navigate('/orders')" style="width: 100%; justify-content: center;">
                            View My Orders
                        </button>
                        <button class="btn btn-secondary" onclick="navigate('/functions')" style="width: 100%; justify-content: center;">
                            Try Serverless Functions
                        </button>
                    ` : `
                        <button class="btn btn-primary" onclick="navigate('/login')" style="width: 100%; justify-content: center;">
                            Sign In
                        </button>
                        <button class="btn btn-secondary" onclick="navigate('/register')" style="width: 100%; justify-content: center;">
                            Create Account
                        </button>
                        <button class="btn btn-secondary" onclick="navigate('/products')" style="width: 100%; justify-content: center;">
                            Browse Products
                        </button>
                    `}
                </div>
            </div>
        </div>
    `;
}

function renderLogin(container) {
    if (state.user) {
        navigate('/');
        return;
    }

    container.innerHTML = `
        <div class="auth-container">
            <div class="auth-card">
                <h2 class="auth-title">Welcome Back</h2>
                <p class="auth-subtitle">Sign in to your account to continue</p>
                
                <form id="login-form">
                    <div class="form-group">
                        <label class="form-label">Email Address</label>
                        <input type="email" class="input" id="login-email" placeholder="you@example.com" required>
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Password</label>
                        <input type="password" class="input" id="login-password" placeholder="••••••••" required>
                    </div>
                    
                    <button type="submit" class="btn btn-primary" style="width: 100%; justify-content: center;">
                        Sign In
                    </button>
                </form>
                
                <div class="form-footer">
                    Don't have an account? <a href="#/register">Create one</a>
                </div>
            </div>
        </div>
    `;

    document.getElementById('login-form').addEventListener('submit', async (e) => {
        e.preventDefault();
        const email = document.getElementById('login-email').value;
        const password = document.getElementById('login-password').value;
        await login(email, password);
    });
}

function renderRegister(container) {
    if (state.user) {
        navigate('/');
        return;
    }

    container.innerHTML = `
        <div class="auth-container">
            <div class="auth-card">
                <h2 class="auth-title">Create Account</h2>
                <p class="auth-subtitle">Join MicroShop today</p>
                
                <form id="register-form">
                    <div class="grid grid-2" style="gap: 1rem;">
                        <div class="form-group" style="margin-bottom: 0;">
                            <label class="form-label">First Name</label>
                            <input type="text" class="input" id="reg-firstname" placeholder="John" required>
                        </div>
                        <div class="form-group" style="margin-bottom: 0;">
                            <label class="form-label">Last Name</label>
                            <input type="text" class="input" id="reg-lastname" placeholder="Doe" required>
                        </div>
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Email Address</label>
                        <input type="email" class="input" id="reg-email" placeholder="you@example.com" required>
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Password</label>
                        <input type="password" class="input" id="reg-password" placeholder="Min 8 characters" required minlength="8">
                    </div>
                    
                    <button type="submit" class="btn btn-primary" style="width: 100%; justify-content: center;">
                        Create Account
                    </button>
                </form>
                
                <div class="form-footer">
                    Already have an account? <a href="#/login">Sign in</a>
                </div>
            </div>
        </div>
    `;

    document.getElementById('register-form').addEventListener('submit', async (e) => {
        e.preventDefault();
        await register({
            firstName: document.getElementById('reg-firstname').value,
            lastName: document.getElementById('reg-lastname').value,
            email: document.getElementById('reg-email').value,
            password: document.getElementById('reg-password').value
        });
    });
}

async function renderProducts(container) {
    try {
        const response = await fetch(`${API_BASE}/products`);
        const data = await response.json();

        container.innerHTML = `
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 2rem;">
                <div>
                    <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">Products</h1>
                    <p style="color: var(--text-secondary);">${data.pagination.total} products available</p>
                </div>
                <div style="display: flex; gap: 1rem;">
                    <input type="text" class="input" placeholder="Search products..." style="width: 250px;" id="product-search">
                </div>
            </div>

            <div class="grid grid-3" id="products-grid">
                ${data.products.map(product => `
                    <div class="card" style="cursor: pointer;" onclick="navigate('/products/${product.id}')">
                        <img src="${product.imageUrl || 'https://picsum.photos/seed/' + product.id + '/400/250'}" 
                             alt="${product.name}"
                             style="width: 100%; height: 180px; object-fit: cover; border-radius: 10px; margin-bottom: 1rem;">
                        <h3 style="font-size: 1rem; margin-bottom: 0.5rem;">${product.name}</h3>
                        <p style="font-size: 0.85rem; color: var(--text-secondary); margin-bottom: 0.75rem; height: 40px; overflow: hidden;">
                            ${product.description || 'No description available'}
                        </p>
                        <div style="display: flex; justify-content: space-between; align-items: center;">
                            <span style="font-size: 1.25rem; font-weight: 700; color: var(--accent-secondary);">
                                $${product.price.toFixed(2)}
                            </span>
                            <span class="status ${product.stockQuantity > 0 ? 'status-success' : 'status-danger'}">
                                <span class="status-dot"></span>
                                ${product.stockQuantity > 0 ? `${product.stockQuantity} in stock` : 'Out of stock'}
                            </span>
                        </div>
                    </div>
                `).join('')}
            </div>
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Failed to load products</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="renderProducts(document.getElementById('mfe-container'))">Retry</button>
            </div>
        `;
    }
}

async function renderProductDetail(container, params) {
    try {
        const response = await fetch(`${API_BASE}/products/${params.id}`);
        if (!response.ok) throw new Error('Product not found');
        const product = await response.json();

        container.innerHTML = `
            <button class="btn btn-secondary" onclick="navigate('/products')" style="margin-bottom: 1.5rem;">
                ← Back to Products
            </button>

            <div class="grid grid-2" style="gap: 2rem;">
                <div>
                    <img src="${product.imageUrl || 'https://picsum.photos/seed/' + product.id + '/600/400'}" 
                         alt="${product.name}"
                         style="width: 100%; height: 400px; object-fit: cover; border-radius: 16px;">
                </div>
                
                <div class="card">
                    <span class="code" style="margin-bottom: 0.5rem; display: inline-block;">${product.category || 'General'}</span>
                    <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 1rem;">${product.name}</h1>
                    <p style="color: var(--text-secondary); margin-bottom: 1.5rem; line-height: 1.6;">
                        ${product.description || 'No description available for this product.'}
                    </p>
                    
                    <div style="font-size: 2rem; font-weight: 700; color: var(--accent-secondary); margin-bottom: 1rem;">
                        $${product.price.toFixed(2)}
                    </div>
                    
                    <div style="margin-bottom: 1.5rem;">
                        <span class="status ${product.stockQuantity > 0 ? 'status-success' : 'status-danger'}">
                            <span class="status-dot"></span>
                            ${product.stockQuantity > 0 ? `${product.stockQuantity} units in stock` : 'Out of stock'}
                        </span>
                    </div>
                    
                    ${state.user ? `
                        <div style="display: flex; gap: 1rem; align-items: center; margin-bottom: 1rem;">
                            <label style="font-weight: 500;">Quantity:</label>
                            <input type="number" class="input" id="order-quantity" value="1" min="1" max="${product.stockQuantity}" style="width: 100px;">
                        </div>
                        <button class="btn btn-primary" onclick="addToOrder(${product.id})" ${product.stockQuantity === 0 ? 'disabled' : ''}>
                            Add to Order
                        </button>
                    ` : `
                        <p style="color: var(--text-muted); margin-bottom: 1rem;">Please sign in to place an order</p>
                        <button class="btn btn-primary" onclick="navigate('/login')">
                            Sign In to Order
                        </button>
                    `}
                </div>
            </div>
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Product Not Found</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="navigate('/products')">Back to Products</button>
            </div>
        `;
    }
}

async function addToOrder(productId) {
    if (!state.user) {
        navigate('/login');
        return;
    }

    const quantity = parseInt(document.getElementById('order-quantity').value);
    
    try {
        const response = await api.post('/orders', {
            items: [{ productId, quantity }],
            shippingAddress: '123 Main St, City, Country' // In real app, get from user profile
        });

        if (response.ok) {
            const order = await response.json();
            showToast(`Order #${order.id} created successfully!`, 'success');
            navigate('/orders');
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to create order', 'error');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

async function renderOrders(container) {
    if (!state.user) {
        navigate('/login');
        return;
    }

    try {
        const response = await api.get('/orders');
        const data = await response.json();

        container.innerHTML = `
            <div style="margin-bottom: 2rem;">
                <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">My Orders</h1>
                <p style="color: var(--text-secondary);">${data.pagination.total} orders total</p>
            </div>

            ${data.orders.length === 0 ? `
                <div class="card" style="text-align: center; padding: 3rem;">
                    <h3>No orders yet</h3>
                    <p style="color: var(--text-secondary); margin: 1rem 0;">Start shopping to see your orders here</p>
                    <button class="btn btn-primary" onclick="navigate('/products')">Browse Products</button>
                </div>
            ` : `
                <div style="display: flex; flex-direction: column; gap: 1rem;">
                    ${data.orders.map(order => `
                        <div class="card" style="cursor: pointer;" onclick="navigate('/orders/${order.id}')">
                            <div style="display: flex; justify-content: space-between; align-items: start; flex-wrap: wrap; gap: 1rem;">
                                <div>
                                    <div style="font-weight: 600; font-size: 1.125rem;">Order #${order.id}</div>
                                    <div style="color: var(--text-muted); font-size: 0.875rem;">${formatDate(order.createdAt)}</div>
                                </div>
                                <div style="text-align: right;">
                                    <span class="status ${getStatusClass(order.status)}">
                                        <span class="status-dot"></span>
                                        ${order.status}
                                    </span>
                                    <div style="font-size: 1.25rem; font-weight: 700; color: var(--accent-secondary); margin-top: 0.5rem;">
                                        $${order.totalAmount.toFixed(2)}
                                    </div>
                                </div>
                            </div>
                            <div style="margin-top: 1rem; color: var(--text-secondary); font-size: 0.875rem;">
                                ${order.items.length} item(s)
                            </div>
                        </div>
                    `).join('')}
                </div>
            `}
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Failed to load orders</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="renderOrders(document.getElementById('mfe-container'))">Retry</button>
            </div>
        `;
    }
}

async function renderOrderDetail(container, params) {
    if (!state.user) {
        navigate('/login');
        return;
    }

    try {
        const response = await api.get(`/orders/${params.id}`);
        if (!response.ok) throw new Error('Order not found');
        const order = await response.json();

        container.innerHTML = `
            <button class="btn btn-secondary" onclick="navigate('/orders')" style="margin-bottom: 1.5rem;">
                ← Back to Orders
            </button>

            <div class="card" style="margin-bottom: 1.5rem;">
                <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 1rem;">
                    <div>
                        <h1 style="font-size: 1.5rem; font-weight: 700;">Order #${order.id}</h1>
                        <p style="color: var(--text-muted);">${formatDate(order.createdAt)}</p>
                    </div>
                    <span class="status ${getStatusClass(order.status)}" style="font-size: 0.875rem; padding: 0.5rem 1rem;">
                        <span class="status-dot"></span>
                        ${order.status.toUpperCase()}
                    </span>
                </div>
            </div>

            <div class="grid grid-2" style="gap: 1.5rem;">
                <div class="card">
                    <h3 style="margin-bottom: 1rem;">Order Items</h3>
                    <div style="display: flex; flex-direction: column; gap: 1rem;">
                        ${order.items.map(item => `
                            <div style="display: flex; justify-content: space-between; align-items: center; padding-bottom: 1rem; border-bottom: 1px solid var(--border-color);">
                                <div>
                                    <div style="font-weight: 500;">${item.productName || 'Product #' + item.productId}</div>
                                    <div style="color: var(--text-muted); font-size: 0.875rem;">Qty: ${item.quantity} × $${item.unitPrice.toFixed(2)}</div>
                                </div>
                                <div style="font-weight: 600;">$${(item.quantity * item.unitPrice).toFixed(2)}</div>
                            </div>
                        `).join('')}
                    </div>
                    <div style="display: flex; justify-content: space-between; margin-top: 1rem; font-size: 1.25rem; font-weight: 700;">
                        <span>Total</span>
                        <span style="color: var(--accent-secondary);">$${order.totalAmount.toFixed(2)}</span>
                    </div>
                </div>

                <div class="card">
                    <h3 style="margin-bottom: 1rem;">Shipping Address</h3>
                    <p style="color: var(--text-secondary); line-height: 1.6;">${order.shippingAddress}</p>
                    
                    ${['pending', 'confirmed'].includes(order.status) ? `
                        <button class="btn btn-secondary" onclick="cancelOrder(${order.id})" style="margin-top: 1.5rem; width: 100%; justify-content: center;">
                            Cancel Order
                        </button>
                    ` : ''}
                </div>
            </div>
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Order Not Found</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="navigate('/orders')">Back to Orders</button>
            </div>
        `;
    }
}

async function cancelOrder(orderId) {
    if (!confirm('Are you sure you want to cancel this order?')) return;

    try {
        const response = await api.post(`/orders/${orderId}/cancel`, {});
        if (response.ok) {
            showToast('Order cancelled successfully', 'success');
            navigate('/orders');
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to cancel order', 'error');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

async function renderFunctions(container) {
    try {
        const response = await fetch(`${API_BASE}/functions`);
        const data = await response.json();

        container.innerHTML = `
            <div style="margin-bottom: 2rem;">
                <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">Serverless Functions</h1>
                <p style="color: var(--text-secondary);">Execute FaaS functions on demand</p>
            </div>

            <div class="grid grid-2" style="gap: 1.5rem;">
                <div>
                    <h3 style="margin-bottom: 1rem;">Available Functions</h3>
                    <div style="display: flex; flex-direction: column; gap: 1rem;">
                        ${data.functions.map(fn => `
                            <div class="card" style="cursor: pointer;" onclick="selectFunction('${fn.id}', '${fn.name}')">
                                <div style="display: flex; justify-content: space-between; align-items: start;">
                                    <div>
                                        <h4 style="margin-bottom: 0.25rem;">${fn.name}</h4>
                                        <p style="color: var(--text-secondary); font-size: 0.875rem;">${fn.description}</p>
                                    </div>
                                    <span class="code">${fn.id}</span>
                                </div>
                            </div>
                        `).join('')}
                    </div>
                </div>

                <div class="card">
                    <h3 style="margin-bottom: 1rem;">Function Tester</h3>
                    <div class="form-group">
                        <label class="form-label">Selected Function</label>
                        <input type="text" class="input" id="selected-function" placeholder="Click a function to select" readonly>
                    </div>
                    <div class="form-group">
                        <label class="form-label">Input (JSON)</label>
                        <textarea class="input" id="function-input" rows="5" placeholder='{"key": "value"}'></textarea>
                    </div>
                    <button class="btn btn-primary" onclick="invokeFunction()" style="width: 100%; justify-content: center; margin-bottom: 1rem;">
                        Invoke Function
                    </button>
                    <div class="form-group">
                        <label class="form-label">Output</label>
                        <pre id="function-output" style="background: var(--bg-secondary); padding: 1rem; border-radius: 8px; font-family: 'JetBrains Mono', monospace; font-size: 0.8rem; overflow-x: auto; min-height: 100px; color: var(--text-secondary);">// Output will appear here</pre>
                    </div>
                </div>
            </div>
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Failed to load functions</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="renderFunctions(document.getElementById('mfe-container'))">Retry</button>
            </div>
        `;
    }
}

let selectedFunctionId = null;

function selectFunction(id, name) {
    selectedFunctionId = id;
    document.getElementById('selected-function').value = name;
    
    // Pre-fill sample input based on function
    const sampleInputs = {
        'calculate-discount': '{\n  "orderTotal": 100,\n  "customerTier": "gold"\n}',
        'validate-email': '{\n  "email": "user@example.com"\n}',
        'calculate-shipping': '{\n  "weight": 5,\n  "distance": 100,\n  "express": true\n}',
        'generate-invoice-number': '{\n  "prefix": "INV"\n}',
        'text-analysis': '{\n  "text": "Hello, this is a sample text for analysis."\n}'
    };
    
    document.getElementById('function-input').value = sampleInputs[id] || '{}';
}

async function invokeFunction() {
    if (!selectedFunctionId) {
        showToast('Please select a function first', 'warning');
        return;
    }

    const inputEl = document.getElementById('function-input');
    const outputEl = document.getElementById('function-output');
    
    let input;
    try {
        input = JSON.parse(inputEl.value || '{}');
    } catch {
        showToast('Invalid JSON input', 'error');
        return;
    }

    outputEl.textContent = '// Executing...';

    try {
        const response = await fetch(`${API_BASE}/functions/${selectedFunctionId}/invoke`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(input)
        });

        const result = await response.json();
        outputEl.textContent = JSON.stringify(result, null, 2);
        
        if (result.success) {
            showToast(`Function executed in ${result.executionTime}`, 'success');
        } else {
            showToast('Function returned an error', 'warning');
        }
    } catch (error) {
        outputEl.textContent = `// Error: ${error.message}`;
        showToast('Function invocation failed', 'error');
    }
}

// ===========================================
// ADMIN PAGE RENDERERS
// ===========================================

function isAdmin() {
    return state.user && state.user.role === 'admin';
}

async function renderAdminDashboard(container) {
    if (!isAdmin()) {
        showToast('Access denied. Admin only.', 'error');
        navigate('/');
        return;
    }

    container.innerHTML = `
        <div style="margin-bottom: 2rem;">
            <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">Admin Dashboard</h1>
            <p style="color: var(--text-secondary);">Manage your store</p>
        </div>

        <div class="grid grid-4" style="margin-bottom: 2rem;">
            <div class="card" style="cursor: pointer;" onclick="navigate('/admin/products')">
                <div style="font-size: 2.5rem; margin-bottom: 0.5rem;">📦</div>
                <div style="font-size: 1.5rem; font-weight: 700;" id="stat-products">-</div>
                <div style="color: var(--text-secondary);">Products</div>
            </div>
            <div class="card" style="cursor: pointer;" onclick="navigate('/admin/orders')">
                <div style="font-size: 2.5rem; margin-bottom: 0.5rem;">🛒</div>
                <div style="font-size: 1.5rem; font-weight: 700;" id="stat-orders">-</div>
                <div style="color: var(--text-secondary);">Total Orders</div>
            </div>
            <div class="card">
                <div style="font-size: 2.5rem; margin-bottom: 0.5rem;">👥</div>
                <div style="font-size: 1.5rem; font-weight: 700;" id="stat-users">-</div>
                <div style="color: var(--text-secondary);">Users</div>
            </div>
            <div class="card">
                <div style="font-size: 2.5rem; margin-bottom: 0.5rem;">💰</div>
                <div style="font-size: 1.5rem; font-weight: 700;" id="stat-revenue">-</div>
                <div style="color: var(--text-secondary);">Revenue</div>
            </div>
        </div>

        <div class="grid grid-2">
            <div class="card">
                <h3 style="margin-bottom: 1rem;">Quick Actions</h3>
                <div style="display: flex; flex-direction: column; gap: 0.75rem;">
                    <button class="btn btn-primary" onclick="navigate('/admin/products/new')" style="width: 100%; justify-content: center;">
                        + Add New Product
                    </button>
                    <button class="btn btn-secondary" onclick="navigate('/admin/products')" style="width: 100%; justify-content: center;">
                        Manage Products
                    </button>
                    <button class="btn btn-secondary" onclick="navigate('/admin/orders')" style="width: 100%; justify-content: center;">
                        View All Orders
                    </button>
                </div>
            </div>
            <div class="card">
                <h3 style="margin-bottom: 1rem;">Recent Orders</h3>
                <div id="recent-orders" style="color: var(--text-secondary);">Loading...</div>
            </div>
        </div>
    `;

    // Load stats
    loadAdminStats();
}

async function loadAdminStats() {
    try {
        // Load products count
        const productsRes = await fetch(`${API_BASE}/products`);
        const productsData = await productsRes.json();
        document.getElementById('stat-products').textContent = productsData.pagination.total;

        // Load orders
        const ordersRes = await api.get('/orders/admin/all');
        if (ordersRes.ok) {
            const ordersData = await ordersRes.json();
            document.getElementById('stat-orders').textContent = ordersData.pagination.total;
            
            // Calculate revenue
            const revenue = ordersData.orders.reduce((sum, o) => sum + o.totalAmount, 0);
            document.getElementById('stat-revenue').textContent = '$' + revenue.toFixed(2);

            // Show recent orders
            const recentOrders = ordersData.orders.slice(0, 5);
            document.getElementById('recent-orders').innerHTML = recentOrders.length > 0 
                ? recentOrders.map(o => `
                    <div style="display: flex; justify-content: space-between; padding: 0.5rem 0; border-bottom: 1px solid var(--border-color);">
                        <span>Order #${o.id}</span>
                        <span class="status ${getStatusClass(o.status)}"><span class="status-dot"></span>${o.status}</span>
                    </div>
                `).join('')
                : '<div style="text-align: center;">No orders yet</div>';
        }

        // Load users count (admin only)
        const usersRes = await api.get('/users');
        if (usersRes.ok) {
            const usersData = await usersRes.json();
            document.getElementById('stat-users').textContent = usersData.pagination.total;
        }
    } catch (error) {
        console.error('Failed to load admin stats:', error);
    }
}

async function renderAdminProducts(container) {
    if (!isAdmin()) {
        showToast('Access denied. Admin only.', 'error');
        navigate('/');
        return;
    }

    try {
        const response = await fetch(`${API_BASE}/products?limit=100`);
        const data = await response.json();

        container.innerHTML = `
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 2rem;">
                <div>
                    <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">Manage Products</h1>
                    <p style="color: var(--text-secondary);">${data.pagination.total} products</p>
                </div>
                <button class="btn btn-primary" onclick="navigate('/admin/products/new')">
                    + Add Product
                </button>
            </div>

            <div class="card">
                <table style="width: 100%; border-collapse: collapse;">
                    <thead>
                        <tr style="border-bottom: 1px solid var(--border-color);">
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">ID</th>
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">Product</th>
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">Category</th>
                            <th style="text-align: right; padding: 1rem 0.5rem; color: var(--text-muted);">Price</th>
                            <th style="text-align: right; padding: 1rem 0.5rem; color: var(--text-muted);">Stock</th>
                            <th style="text-align: right; padding: 1rem 0.5rem; color: var(--text-muted);">Actions</th>
                        </tr>
                    </thead>
                    <tbody>
                        ${data.products.map(p => `
                            <tr style="border-bottom: 1px solid var(--border-color);">
                                <td style="padding: 1rem 0.5rem;">#${p.id}</td>
                                <td style="padding: 1rem 0.5rem;">
                                    <div style="display: flex; align-items: center; gap: 0.75rem;">
                                        <img src="${p.imageUrl || 'https://picsum.photos/seed/' + p.id + '/40/40'}" 
                                             style="width: 40px; height: 40px; border-radius: 8px; object-fit: cover;">
                                        <span style="font-weight: 500;">${p.name}</span>
                                    </div>
                                </td>
                                <td style="padding: 1rem 0.5rem;"><span class="code">${p.category || '-'}</span></td>
                                <td style="padding: 1rem 0.5rem; text-align: right; font-weight: 600;">$${p.price.toFixed(2)}</td>
                                <td style="padding: 1rem 0.5rem; text-align: right;">
                                    <span class="status ${p.stockQuantity > 10 ? 'status-success' : p.stockQuantity > 0 ? 'status-warning' : 'status-danger'}">
                                        <span class="status-dot"></span>${p.stockQuantity}
                                    </span>
                                </td>
                                <td style="padding: 1rem 0.5rem; text-align: right;">
                                    <button class="btn btn-secondary" style="padding: 0.5rem 0.75rem; font-size: 0.75rem;" onclick="navigate('/admin/products/${p.id}/edit')">Edit</button>
                                    <button class="btn btn-secondary" style="padding: 0.5rem 0.75rem; font-size: 0.75rem; margin-left: 0.5rem; color: var(--danger);" onclick="deleteProduct(${p.id})">Delete</button>
                                </td>
                            </tr>
                        `).join('')}
                    </tbody>
                </table>
            </div>

            <div style="margin-top: 1rem;">
                <button class="btn btn-secondary" onclick="navigate('/admin')">← Back to Dashboard</button>
            </div>
        `;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Failed to load products</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="navigate('/admin')">Back to Dashboard</button>
            </div>
        `;
    }
}

async function deleteProduct(productId) {
    if (!confirm('Are you sure you want to delete this product?')) return;

    try {
        const response = await api.delete(`/products/${productId}`);
        if (response.ok) {
            showToast('Product deleted successfully', 'success');
            navigate('/admin/products');
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to delete product', 'error');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

function renderAdminProductForm(container) {
    if (!isAdmin()) {
        showToast('Access denied. Admin only.', 'error');
        navigate('/');
        return;
    }

    container.innerHTML = `
        <div style="max-width: 600px; margin: 0 auto;">
            <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 2rem;">Add New Product</h1>
            
            <div class="card">
                <form id="product-form">
                    <div class="form-group">
                        <label class="form-label">Product Name *</label>
                        <input type="text" class="input" id="product-name" required>
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Description</label>
                        <textarea class="input" id="product-description" rows="3"></textarea>
                    </div>
                    
                    <div class="grid grid-2" style="gap: 1rem;">
                        <div class="form-group" style="margin-bottom: 0;">
                            <label class="form-label">Price *</label>
                            <input type="number" class="input" id="product-price" step="0.01" min="0" required>
                        </div>
                        <div class="form-group" style="margin-bottom: 0;">
                            <label class="form-label">Stock Quantity</label>
                            <input type="number" class="input" id="product-stock" min="0" value="0">
                        </div>
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Category</label>
                        <input type="text" class="input" id="product-category" placeholder="e.g. Electronics">
                    </div>
                    
                    <div class="form-group">
                        <label class="form-label">Image URL</label>
                        <input type="url" class="input" id="product-image" placeholder="https://...">
                    </div>
                    
                    <div style="display: flex; gap: 1rem; margin-top: 1.5rem;">
                        <button type="submit" class="btn btn-primary" style="flex: 1; justify-content: center;">
                            Create Product
                        </button>
                        <button type="button" class="btn btn-secondary" onclick="navigate('/admin/products')">
                            Cancel
                        </button>
                    </div>
                </form>
            </div>
        </div>
    `;

    document.getElementById('product-form').addEventListener('submit', async (e) => {
        e.preventDefault();
        await createProduct();
    });
}

async function createProduct() {
    const productData = {
        name: document.getElementById('product-name').value,
        description: document.getElementById('product-description').value,
        price: parseFloat(document.getElementById('product-price').value),
        stockQuantity: parseInt(document.getElementById('product-stock').value) || 0,
        category: document.getElementById('product-category').value,
        imageUrl: document.getElementById('product-image').value
    };

    try {
        const response = await api.post('/products', productData);
        if (response.ok) {
            showToast('Product created successfully', 'success');
            navigate('/admin/products');
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to create product', 'error');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

async function renderAdminProductEdit(container, params) {
    if (!isAdmin()) {
        showToast('Access denied. Admin only.', 'error');
        navigate('/');
        return;
    }

    try {
        const response = await fetch(`${API_BASE}/products/${params.id}`);
        if (!response.ok) throw new Error('Product not found');
        const product = await response.json();

        container.innerHTML = `
            <div style="max-width: 600px; margin: 0 auto;">
                <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 2rem;">Edit Product</h1>
                
                <div class="card">
                    <form id="product-edit-form">
                        <input type="hidden" id="edit-product-id" value="${product.id}">
                        
                        <div class="form-group">
                            <label class="form-label">Product Name *</label>
                            <input type="text" class="input" id="product-name" value="${product.name}" required>
                        </div>
                        
                        <div class="form-group">
                            <label class="form-label">Description</label>
                            <textarea class="input" id="product-description" rows="3">${product.description || ''}</textarea>
                        </div>
                        
                        <div class="grid grid-2" style="gap: 1rem;">
                            <div class="form-group" style="margin-bottom: 0;">
                                <label class="form-label">Price *</label>
                                <input type="number" class="input" id="product-price" step="0.01" min="0" value="${product.price}" required>
                            </div>
                            <div class="form-group" style="margin-bottom: 0;">
                                <label class="form-label">Stock Quantity</label>
                                <input type="number" class="input" id="product-stock" min="0" value="${product.stockQuantity}">
                            </div>
                        </div>
                        
                        <div class="form-group">
                            <label class="form-label">Category</label>
                            <input type="text" class="input" id="product-category" value="${product.category || ''}">
                        </div>
                        
                        <div class="form-group">
                            <label class="form-label">Image URL</label>
                            <input type="url" class="input" id="product-image" value="${product.imageUrl || ''}">
                        </div>
                        
                        <div style="display: flex; gap: 1rem; margin-top: 1.5rem;">
                            <button type="submit" class="btn btn-primary" style="flex: 1; justify-content: center;">
                                Save Changes
                            </button>
                            <button type="button" class="btn btn-secondary" onclick="navigate('/admin/products')">
                                Cancel
                            </button>
                        </div>
                    </form>
                </div>
            </div>
        `;

        document.getElementById('product-edit-form').addEventListener('submit', async (e) => {
            e.preventDefault();
            await updateProduct(params.id);
        });
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Product Not Found</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="navigate('/admin/products')">Back to Products</button>
            </div>
        `;
    }
}

async function updateProduct(productId) {
    const productData = {
        name: document.getElementById('product-name').value,
        description: document.getElementById('product-description').value,
        price: parseFloat(document.getElementById('product-price').value),
        stockQuantity: parseInt(document.getElementById('product-stock').value) || 0,
        category: document.getElementById('product-category').value,
        imageUrl: document.getElementById('product-image').value
    };

    try {
        const response = await api.put(`/products/${productId}`, productData);
        if (response.ok) {
            showToast('Product updated successfully', 'success');
            navigate('/admin/products');
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to update product', 'error');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

async function renderAdminOrders(container) {
    if (!isAdmin()) {
        showToast('Access denied. Admin only.', 'error');
        navigate('/');
        return;
    }

    try {
        const response = await api.get('/orders/admin/all?limit=100');
        if (!response.ok) throw new Error('Failed to load orders');
        const data = await response.json();

        container.innerHTML = `
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 2rem;">
                <div>
                    <h1 style="font-size: 2rem; font-weight: 700; margin-bottom: 0.25rem;">All Orders</h1>
                    <p style="color: var(--text-secondary);">${data.pagination.total} orders total</p>
                </div>
                <div style="display: flex; gap: 0.5rem;">
                    <select class="input" id="status-filter" style="width: auto;" onchange="filterOrders()">
                        <option value="">All Statuses</option>
                        <option value="pending">Pending</option>
                        <option value="confirmed">Confirmed</option>
                        <option value="processing">Processing</option>
                        <option value="shipped">Shipped</option>
                        <option value="delivered">Delivered</option>
                        <option value="cancelled">Cancelled</option>
                    </select>
                </div>
            </div>

            <div class="card">
                <table style="width: 100%; border-collapse: collapse;" id="orders-table">
                    <thead>
                        <tr style="border-bottom: 1px solid var(--border-color);">
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">Order ID</th>
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">User ID</th>
                            <th style="text-align: left; padding: 1rem 0.5rem; color: var(--text-muted);">Date</th>
                            <th style="text-align: right; padding: 1rem 0.5rem; color: var(--text-muted);">Total</th>
                            <th style="text-align: center; padding: 1rem 0.5rem; color: var(--text-muted);">Status</th>
                            <th style="text-align: right; padding: 1rem 0.5rem; color: var(--text-muted);">Actions</th>
                        </tr>
                    </thead>
                    <tbody id="orders-tbody">
                        ${renderOrderRows(data.orders)}
                    </tbody>
                </table>
            </div>

            <div style="margin-top: 1rem;">
                <button class="btn btn-secondary" onclick="navigate('/admin')">← Back to Dashboard</button>
            </div>
        `;

        // Store orders for filtering
        window.allOrders = data.orders;
    } catch (error) {
        container.innerHTML = `
            <div class="card" style="text-align: center; padding: 3rem;">
                <h2>Failed to load orders</h2>
                <p style="color: var(--text-secondary); margin: 1rem 0;">${error.message}</p>
                <button class="btn btn-primary" onclick="navigate('/admin')">Back to Dashboard</button>
            </div>
        `;
    }
}

function renderOrderRows(orders) {
    if (orders.length === 0) {
        return '<tr><td colspan="6" style="text-align: center; padding: 2rem; color: var(--text-muted);">No orders found</td></tr>';
    }

    return orders.map(o => `
        <tr style="border-bottom: 1px solid var(--border-color);" data-status="${o.status}">
            <td style="padding: 1rem 0.5rem; font-weight: 600;">#${o.id}</td>
            <td style="padding: 1rem 0.5rem;">User #${o.userId}</td>
            <td style="padding: 1rem 0.5rem; color: var(--text-secondary);">${formatDate(o.createdAt)}</td>
            <td style="padding: 1rem 0.5rem; text-align: right; font-weight: 600;">$${o.totalAmount.toFixed(2)}</td>
            <td style="padding: 1rem 0.5rem; text-align: center;">
                <span class="status ${getStatusClass(o.status)}"><span class="status-dot"></span>${o.status}</span>
            </td>
            <td style="padding: 1rem 0.5rem; text-align: right;">
                <select class="input" style="width: auto; padding: 0.5rem; font-size: 0.75rem;" onchange="updateOrderStatus(${o.id}, this.value)">
                    <option value="pending" ${o.status === 'pending' ? 'selected' : ''}>Pending</option>
                    <option value="confirmed" ${o.status === 'confirmed' ? 'selected' : ''}>Confirmed</option>
                    <option value="processing" ${o.status === 'processing' ? 'selected' : ''}>Processing</option>
                    <option value="shipped" ${o.status === 'shipped' ? 'selected' : ''}>Shipped</option>
                    <option value="delivered" ${o.status === 'delivered' ? 'selected' : ''}>Delivered</option>
                    <option value="cancelled" ${o.status === 'cancelled' ? 'selected' : ''}>Cancelled</option>
                </select>
            </td>
        </tr>
    `).join('');
}

function filterOrders() {
    const status = document.getElementById('status-filter').value;
    const filtered = status ? window.allOrders.filter(o => o.status === status) : window.allOrders;
    document.getElementById('orders-tbody').innerHTML = renderOrderRows(filtered);
}

async function updateOrderStatus(orderId, newStatus) {
    try {
        const response = await api.request(`/orders/${orderId}/status`, {
            method: 'PATCH',
            body: JSON.stringify({ status: newStatus })
        });

        if (response.ok) {
            showToast(`Order #${orderId} updated to ${newStatus}`, 'success');
            // Update local data
            const order = window.allOrders.find(o => o.id === orderId);
            if (order) order.status = newStatus;
        } else {
            const error = await response.json();
            showToast(error.error || 'Failed to update order', 'error');
            // Reload to reset dropdown
            navigate('/admin/orders');
        }
    } catch (error) {
        showToast(error.message, 'error');
    }
}

// ===========================================
// UTILITY FUNCTIONS
// ===========================================

function formatDate(dateStr) {
    return new Date(dateStr).toLocaleDateString('en-US', {
        year: 'numeric',
        month: 'short',
        day: 'numeric',
        hour: '2-digit',
        minute: '2-digit'
    });
}

function formatTime(dateStr) {
    const date = new Date(dateStr);
    const now = new Date();
    const diff = (now - date) / 1000;

    if (diff < 60) return 'Just now';
    if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
    return date.toLocaleDateString();
}

function getStatusClass(status) {
    const classes = {
        pending: 'status-warning',
        confirmed: 'status-success',
        processing: 'status-warning',
        shipped: 'status-success',
        delivered: 'status-success',
        cancelled: 'status-danger'
    };
    return classes[status] || 'status-warning';
}

// ===========================================
// INITIALIZATION
// ===========================================

function init() {
    // Load saved auth state
    state.user = storage.get('user');
    state.token = storage.get('token');
    state.refreshToken = storage.get('refreshToken');

    updateUserUI();

    // Initialize WebSocket if logged in
    if (state.user) {
        initWebSocket();
    }

    // Setup router
    window.addEventListener('hashchange', router);
    router();

    // Close notifications panel when clicking outside
    document.addEventListener('click', (e) => {
        const panel = document.getElementById('notifications-panel');
        const bell = document.querySelector('.notification-bell');
        if (!panel.contains(e.target) && !bell.contains(e.target)) {
            panel.classList.remove('show');
        }
    });

    console.log('🚀 MicroShop Shell Application initialized');
}

// Start the application
document.addEventListener('DOMContentLoaded', init);

