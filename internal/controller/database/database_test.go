package database

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9/logging"
	"github.com/stretchr/testify/assert"
)

func TestMain(m *testing.M) {
	logging.Disable()
	m.Run()
}

func TestRedisDB_TestIsIdle(t *testing.T) {
	// Create a new RedisDB instance
	rdb := NewDatabase("test_db", "pw", nil)

	// Assume it doesn't take more than 1 second to get here
	assert.False(t, rdb.IsIdle(1 * time.Second))

	time.Sleep(2 * time.Second)
	assert.True(t, rdb.IsIdle(1 * time.Second))

	rdb.RecordActivity()
	assert.False(t, rdb.IsIdle(1 * time.Second))

	time.Sleep(2 * time.Second)
	rdb.RefreshStartTime() // Simulate a resume
	assert.False(t, rdb.IsIdle(1 * time.Second))
}

func TestRedisDB_TestUpdateLastRequest(t *testing.T) {
	// Create a new RedisDB instance
	rdb := NewDatabase("test_db", "pw", nil)
	rdb.RefreshStartTime()

	// Test that the last request time is initially nil
	assert.Nil(t, rdb.LatestActivityTime(), "expected LastRequestTime to be nil initially")

	// Update the last request time
	rdb.RecordActivity()

	// Test that the last request time is now set
	rdb.RecordActivity()
	updatedLatestActivity := rdb.LatestActivityTime()
	assert.NotNil(t, updatedLatestActivity, "expected LastRequestTime to be set after update")

	time.Sleep(1 * time.Second) // Sleep for a second to ensure the time changes

	rdb.RecordActivity()
	newLastRequestTime2 := rdb.LatestActivityTime()
	assert.Greater(t, *newLastRequestTime2, *updatedLatestActivity, "expected LastRequestTime to be updated to a later time after second update")
}
