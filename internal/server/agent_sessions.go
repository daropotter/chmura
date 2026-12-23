package server

import "sync"

// agentSessions records which session owns each connected node. The newest
// session of a node always wins: it usually comes from an agent whose previous
// connection died without the server noticing.
type agentSessions struct {
	mu     sync.Mutex
	owners map[string]chan struct{}
}

func newAgentSessions() *agentSessions {
	return &agentSessions{owners: make(map[string]chan struct{})}
}

// claim makes the caller the owner of nodeID and replaces the previous owner.
// The returned channel closes when a later session replaces the caller. The
// caller must release its claim when its session ends.
func (s *agentSessions) claim(nodeID string) (replaced <-chan struct{}, release func()) {
	own := make(chan struct{})
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous, ok := s.owners[nodeID]; ok {
		close(previous)
	}
	s.owners[nodeID] = own
	return own, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// A replaced session must not remove its successor.
		if s.owners[nodeID] == own {
			delete(s.owners, nodeID)
		}
	}
}
