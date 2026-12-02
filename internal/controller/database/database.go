package database

import (
	"burstkv/internal/controller/pod"
	"burstkv/internal/core/pod_resources"
	"sync"
	"sync/atomic"
	"time"
)

type Database struct {
	mu              sync.Mutex
	id              string
	password        string
	pod             atomic.Pointer[pod.Pod]
	latestActivity  atomic.Int64 // thread-safe
	isDeleted       atomic.Bool
	maxPodResources *pod_resources.PodResources
}

func NewDatabase(id string, password string, maxPodResources *pod_resources.PodResources) *Database {
	return &Database{
		id:              id,
		password:        password,
		maxPodResources: maxPodResources,
	}
}

func (db *Database) MaxPodResources() *pod_resources.PodResources {
	return db.maxPodResources
}

func (db *Database) Lock() {
	db.mu.Lock()
}

func (db *Database) Unlock() {
	db.mu.Unlock()
}

func (db *Database) ID() string {
	return db.id
}

func (db *Database) Password() string {
	return db.password
}

func (db *Database) RecordActivity() {
	db.latestActivity.Store(time.Now().Unix())
}

func (db *Database) LatestActivity() *time.Time {
	ts := db.latestActivity.Load()
	if ts == 0 {
		return nil
	}
	t := time.Unix(ts, 0)
	return &t
}

func (db *Database) IsActiveAndIdle(idleLimit time.Duration) bool {
	lastRequest := db.LatestActivity()
	if lastRequest == nil {
		return false
	}
	return time.Since(*lastRequest) > idleLimit
}

func (db *Database) SetPod(p *pod.Pod) {
	db.pod.Store(p)
}

func (db *Database) Pod() *pod.Pod {
	return db.pod.Load()
}

func (db *Database) IsRunning() bool {
	return db.Pod() != nil
}

func (db *Database) IsDeleted() bool {
	return db.isDeleted.Load()
}

func (db *Database) SetIsDeleted(d bool) {
	db.isDeleted.Store(d)
}
