package server

import (
	"sync"
	"time"
)

// NodeContacts remembers when the server last heard from each node. It starts
// empty with the server and only informs people: no decision depends on it.
type NodeContacts struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (c *NodeContacts) record(nodeID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last == nil {
		c.last = make(map[string]time.Time)
	}
	c.last[nodeID] = time.Now()
}

// since returns the time since the last contact with a node, or false when there
// was none since the server started.
func (c *NodeContacts) since(nodeID string) (time.Duration, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	last, ok := c.last[nodeID]
	return elapsedBetween(last, time.Now()), ok
}
