// Package topology provides a thread-safe store for DuckDB cluster topology
// state, shared between the HA coordinator, Quack gateway, and query router.
package topology

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// Role describes the role of a database node.
type Role string

const (
	RolePrimary Role = "primary"
	RoleStandby Role = "standby"
)

// NodeState holds the runtime state of a single DuckDB Quack node.
type NodeState struct {
	Addr        string    `json:"addr"`
	Role        Role      `json:"role"`
	Healthy     bool      `json:"healthy"`
	LastCheck   time.Time `json:"last_check"`
	LastHealthy time.Time `json:"last_healthy"`
	ConsecFails int       `json:"-"` // not exposed over the wire
}

// Snapshot is a point-in-time view of the full topology, safe to JSON-encode.
type Snapshot struct {
	Primary   NodeState `json:"primary"`
	Standby   NodeState `json:"standby"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Store is a thread-safe holder for cluster topology state.
// It is owned by the HA coordinator and read via its HTTP API by other components.
type Store struct {
	mu        sync.RWMutex
	primary   NodeState
	standby   NodeState
	version   int64
	updatedAt time.Time
}

// New initialises a topology store with the given node addresses.
func New(primaryAddr, standbyAddr string) *Store {
	now := time.Now()
	return &Store{
		primary:   NodeState{Addr: primaryAddr, Role: RolePrimary, Healthy: true, LastCheck: now},
		standby:   NodeState{Addr: standbyAddr, Role: RoleStandby, Healthy: true, LastCheck: now},
		updatedAt: now,
	}
}

func (s *Store) bumpLocked() {
	s.version++
	s.updatedAt = time.Now()
}

// RecordPrimaryCheck updates health state after a health check on the primary.
func (s *Store) RecordPrimaryCheck(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.primary.LastCheck = time.Now()
	if ok {
		s.primary.Healthy = true
		s.primary.ConsecFails = 0
		s.primary.LastHealthy = time.Now()
	} else {
		s.primary.ConsecFails++
		s.primary.Healthy = false
	}
	s.bumpLocked()
}

// RecordStandbyCheck updates health state after a health check on the standby.
func (s *Store) RecordStandbyCheck(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.standby.LastCheck = time.Now()
	if ok {
		s.standby.Healthy = true
		s.standby.ConsecFails = 0
		s.standby.LastHealthy = time.Now()
	} else {
		s.standby.ConsecFails++
		s.standby.Healthy = false
	}
	s.bumpLocked()
}

// PrimaryConsecFails returns how many consecutive checks the primary has failed.
func (s *Store) PrimaryConsecFails() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.primary.ConsecFails
}

// Promote swaps the standby into the primary role.
// It returns an error if the standby is not healthy.
func (s *Store) Promote() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.standby.Healthy {
		return fmt.Errorf("standby %s is not healthy; refusing promotion", s.standby.Addr)
	}
	// Swap addresses: old primary goes to standby slot (unhealthy until confirmed)
	s.primary.Addr, s.standby.Addr = s.standby.Addr, s.primary.Addr
	s.primary.Healthy = true
	s.primary.ConsecFails = 0
	s.standby.Healthy = false
	s.standby.ConsecFails = 0
	s.bumpLocked()
	return nil
}

// Snapshot returns a point-in-time copy of the topology.
func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Snapshot{
		Primary:   s.primary,
		Standby:   s.standby,
		Version:   s.version,
		UpdatedAt: s.updatedAt,
	}
}

// MarshalJSON implements json.Marshaler so the store itself can be encoded.
func (s *Store) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.Snapshot())
}
