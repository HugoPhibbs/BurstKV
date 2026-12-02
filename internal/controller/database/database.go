package database

import (
	"burstkv/internal/controller/pod"
	"burstkv/internal/core/pod_resources"
	"sync"
	"sync/atomic"
	"time"
)

type Database struct {
	mu                 sync.Mutex
	id                 string
	password           string
	pod                atomic.Pointer[pod.Pod]
	latestActivityTime atomic.Pointer[time.Time] // thread-safe
	latestStartTime    atomic.Pointer[time.Time] // On creating/resuming
	isDeleted          atomic.Bool
	maxPodResources    *pod_resources.PodResources
}

func NewDatabase(id string, password string, maxPodResources *pod_resources.PodResources) *Database {
	db := &Database{
		id:              id,
		password:        password,
		maxPodResources: maxPodResources,
	}
	db.RefreshStartTime()
	return db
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
	t := time.Now()
	db.latestActivityTime.Store(&t)
}

func (db *Database) LatestActivityTime() *time.Time {
	return db.latestActivityTime.Load()
}

// Refresh the latest start time - on creation and resumption
func (db *Database) RefreshStartTime() {
	t := time.Now()
	db.latestStartTime.Store(&t)
}

func (db *Database) LatestStartTime() *time.Time {
	return db.latestStartTime.Load()
}

func (db *Database) IsIdle(idleLimit time.Duration) bool {
	latestTime := db.LatestActivityTime()
	latestStartTime := db.LatestStartTime()

	if latestTime == nil || latestTime.Before(*latestStartTime) {
		latestTime = latestStartTime
	}
	return time.Since(*latestTime) > idleLimit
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
