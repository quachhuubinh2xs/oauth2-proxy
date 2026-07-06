package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// SessionState represents the session data.
type SessionState struct {
	ID        string
	CreatedAt time.Time
	ExpiresOn time.Time
}

// SessionStore defines the interface for session operations.
type SessionStore interface {
	Save(ctx context.Context, session *SessionState) error
	Load(ctx context.Context, id string) (*SessionState, error)
	Delete(ctx context.Context, id string) error
}

// MockRedisServer simulates a Redis server with key-value storage and Pub/Sub.
type MockRedisServer struct {
	mu          sync.RWMutex
	data        map[string]*SessionState
	subscribers map[string][]chan string
}

func NewMockRedisServer() *MockRedisServer {
	return &MockRedisServer{
		data:        make(map[string]*SessionState),
		subscribers: make(map[string][]chan string),
	}
}

func (m *MockRedisServer) Set(key string, val *SessionState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = val
}

func (m *MockRedisServer) Get(key string) (*SessionState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	val, ok := m.data[key]
	return val, ok
}

func (m *MockRedisServer) Del(key string) {
	m.mu.Lock()
	delete(m.data, key)
	m.mu.Unlock()
	// Publish invalidation event
	m.Publish("session-invalidations", key)
}

func (m *MockRedisServer) Publish(channel string, message string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, ch := range m.subscribers[channel] {
		select {
		case ch <- message:
		default:
			// Avoid blocking if subscriber is slow
		}
	}
}

func (m *MockRedisServer) Subscribe(channel string) chan string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ch := make(chan string, 100)
	m.subscribers[channel] = append(m.subscribers[channel], ch)
	return ch
}

// RedisSessionStore implements SessionStore using the MockRedisServer.
type RedisSessionStore struct {
	redis *MockRedisServer
}

func NewRedisSessionStore(redis *MockRedisServer) *RedisSessionStore {
	return &RedisSessionStore{redis: redis}
}

func (r *RedisSessionStore) Save(ctx context.Context, session *SessionState) error {
	r.redis.Set(session.ID, session)
	return nil
}

func (r *RedisSessionStore) Load(ctx context.Context, id string) (*SessionState, error) {
	session, ok := r.redis.Get(id)
	if !ok {
		return nil, fmt.Errorf("session not found")
	}
	return session, nil
}

func (r *RedisSessionStore) Delete(ctx context.Context, id string) error {
	r.redis.Del(id)
	return nil
}

// CachedSessionStore wraps a SessionStore with a local in-memory cache
// and listens for invalidation events to keep the cache consistent.
type CachedSessionStore struct {
	underlying SessionStore
	redis      *MockRedisServer // Reference to subscribe to invalidations
	mu         sync.RWMutex
	cache      map[string]*SessionState
}

func NewCachedSessionStore(underlying SessionStore, redis *MockRedisServer) *CachedSessionStore {
	css := &CachedSessionStore{
		underlying: underlying,
		redis:      redis,
		cache:      make(map[string]*SessionState),
	}
	css.startInvalidationListener()
	return css
}

func (c *CachedSessionStore) startInvalidationListener() {
	ch := c.redis.Subscribe("session-invalidations")
	go func() {
		for sessionID := range ch {
			c.mu.Lock()
			delete(c.cache, sessionID)
			c.mu.Unlock()
			fmt.Printf("[Cache] Invalidated session from local cache: %s\n", sessionID)
		}
	}()
}

func (c *CachedSessionStore) Save(ctx context.Context, session *SessionState) error {
	if err := c.underlying.Save(ctx, session); err != nil {
		return err
	}
	c.mu.Lock()
	c.cache[session.ID] = session
	c.mu.Unlock()
	return nil
}

func (c *CachedSessionStore) Load(ctx context.Context, id string) (*SessionState, error) {
	// Check local cache first
	c.mu.RLock()
	session, ok := c.cache[id]
	c.mu.RUnlock()
	if ok {
		fmt.Printf("[Cache] Hit for session: %s\n", id)
		return session, nil
	}

	fmt.Printf("[Cache] Miss for session: %s. Fetching from Redis...\n", id)
	session, err := c.underlying.Load(ctx, id)
	if err != nil {
		return nil, err
	}

	// Cache the retrieved session
	c.mu.Lock()
	c.cache[id] = session
	c.mu.Unlock()
	return session, nil
}

func (c *CachedSessionStore) Delete(ctx context.Context, id string) error {
	// Delete from underlying store (which triggers Pub/Sub invalidation)
	if err := c.underlying.Delete(ctx, id); err != nil {
		return err
	}
	c.mu.Lock()
	delete(c.cache, id)
	c.mu.Unlock()
	return nil
}

func main() {
	fmt.Println("Starting Session Store Cache Invalidation Demo...")

	// 1. Initialize Mock Redis Server and Stores
	redisServer := NewMockRedisServer()
	redisStore := NewRedisSessionStore(redisServer)
	cachedStore := NewCachedSessionStore(redisStore, redisServer)

	ctx := context.Background()
	sessionID := "session_user_123"

	// 2. Save a session
	session := &SessionState{
		ID:        sessionID,
		CreatedAt: time.Now(),
		ExpiresOn: time.Now().Add(1 * time.Hour),
	}
	fmt.Printf("Saving session %s...\n", sessionID)
	err := cachedStore.Save(ctx, session)
	if err != nil {
		fmt.Printf("Error saving session: %v\n", err)
		return
	}

	// 3. Load session (should hit cache)
	_, err = cachedStore.Load(ctx, sessionID)
	if err != nil {
		fmt.Printf("Error loading session: %v\n", err)
		return
	}

	// 4. Simulate external revocation (e.g., redis-cli DEL) directly on Redis
	fmt.Println("\nSimulating external session revocation in Redis (e.g., DEL)...")
	redisServer.Del(sessionID)

	// Give the pub/sub goroutine a moment to process the invalidation
	time.Sleep(100 * time.Millisecond)

	// 5. Attempt to load the session again
	fmt.Println("\nLoading session after revocation...")
	loadedSession, err := cachedStore.Load(ctx, sessionID)
	if err != nil {
		fmt.Printf("Session successfully rejected: %v\n", err)
	} else {
		fmt.Printf("BUG: Session was still served from cache! Session: %+v\n", loadedSession)
	}
}
