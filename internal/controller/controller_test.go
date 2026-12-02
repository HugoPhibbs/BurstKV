package controller

import (
	"burstkv/internal/controller/pod"
	"burstkv/internal/core/pod_resources"
	"burstkv/internal/core"
	"burstkv/internal/db_pod/db_pod_pb"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// Resources used when creating test databases (64MiB, 50 millicores)
var testMaxResources = &pod_resources.PodResources{Memory: 64 * 1024 * 1024, Cpu: 50}

// Hands out pods with unique IPs until `available` runs out.
type fakePodManager struct {
	available int
	claimed   int
	deleted   int
}

func (m *fakePodManager) NumberOfWarmPods(ctx context.Context) (int, error) {
	return m.available, nil
}

func (m *fakePodManager) ResizePod(ctx context.Context, podName string, res *pod_resources.PodResources) error {
	return nil
}

func (m *fakePodManager) ClaimWarmPod(ctx context.Context, maxResources *pod_resources.PodResources) (*pod.Pod, error) {
	if m.claimed >= m.available {
		return nil, core.ErrNoAvailablePods
	}
	m.claimed++
	return pod.NewPod(fmt.Sprintf("pod-%d", m.claimed), fmt.Sprintf("10.0.0.%d", m.claimed)), nil
}

func (m *fakePodManager) DeletePod(ctx context.Context, podName string) error {
	m.deleted++
	return nil
}

func (m *fakePodManager) PodUsedResources(ctx context.Context, podName string) (*pod_resources.PodResources, error) {
	return &pod_resources.PodResources{
		Memory: 64,
		Cpu:    25,
	}, nil
}

func (m *fakePodManager) PodMaxResources(ctx context.Context, podName string) (*pod_resources.PodResources, error) {
	return &pod_resources.PodResources{
		Memory: 128,
		Cpu:    50,
	}, nil
}

type fakeSnapshotStorage struct {
	deleted []string
}

func (s *fakeSnapshotStorage) StorageURL() string {
	return ""
}

func (s *fakeSnapshotStorage) DeleteSnapshot(ctx context.Context, databaseID string) error {
	s.deleted = append(s.deleted, databaseID)
	return nil
}

func (s *fakeSnapshotStorage) PresignedPutURL(ctx context.Context, databaseID string, expiry time.Duration) (string, error) {
	return "http://snapshots.test/put" + databaseID, nil
}

func (s *fakeSnapshotStorage) PresignedGetURL(ctx context.Context, databaseID string, expiry time.Duration) (string, error) {
	return "http://snapshots.test/get" + databaseID, nil
}

// Records every RPC sent, keyed by pod IP.
type fakePodClient struct {
	creates   []*db_pod_pb.CreateDatabaseRequest
	resumes   []*db_pod_pb.ResumeDatabaseRequest
	repliates []*db_pod_pb.ReplicateDatabaseRequest
	migrates  []*db_pod_pb.MigrateDatabaseRequest
	stops     []*db_pod_pb.StopRequest
}

func (c *fakePodClient) CreateDatabase(ctx context.Context, in *db_pod_pb.CreateDatabaseRequest, opts ...grpc.CallOption) (*db_pod_pb.Empty, error) {
	c.creates = append(c.creates, in)
	return &db_pod_pb.Empty{}, nil
}

func (c *fakePodClient) MigrateDatabase(ctx context.Context, in *db_pod_pb.MigrateDatabaseRequest, opts ...grpc.CallOption) (*db_pod_pb.Empty, error) {
	c.migrates = append(c.migrates, in)
	return &db_pod_pb.Empty{}, nil
}

func (c *fakePodClient) ReplicateDatabase(ctx context.Context, in *db_pod_pb.ReplicateDatabaseRequest, opts ...grpc.CallOption) (*db_pod_pb.Empty, error) {
	c.repliates = append(c.repliates, in)
	return &db_pod_pb.Empty{}, nil
}

func (c *fakePodClient) ResumeDatabase(ctx context.Context, in *db_pod_pb.ResumeDatabaseRequest, opts ...grpc.CallOption) (*db_pod_pb.Empty, error) {
	c.resumes = append(c.resumes, in)
	return &db_pod_pb.Empty{}, nil
}

func (c *fakePodClient) Stop(ctx context.Context, in *db_pod_pb.StopRequest, opts ...grpc.CallOption) (*db_pod_pb.Empty, error) {
	c.stops = append(c.stops, in)
	return &db_pod_pb.Empty{}, nil
}

type fakeClientFactory struct {
	clients map[string]*fakePodClient // podIP -> client
	opened  int
	closed  int
}

func (f *fakeClientFactory) NewConnectedClient(podIP string) (db_pod_pb.DBPodClient, func() error, error) {
	if f.clients[podIP] == nil {
		f.clients[podIP] = &fakePodClient{}
	}
	f.opened++
	return f.clients[podIP], func() error { f.closed++; return nil }, nil
}

type testDeps struct {
	podManager      *fakePodManager
	clientFactory   *fakeClientFactory
	snapshotStorage *fakeSnapshotStorage
}

func newTestController(idleLimit time.Duration, availablePods int) (*Controller, *testDeps) {
	deps := &testDeps{
		podManager:      &fakePodManager{available: availablePods},
		clientFactory:   &fakeClientFactory{clients: map[string]*fakePodClient{}},
		snapshotStorage: &fakeSnapshotStorage{},
	}
	c := NewController(idleLimit, time.Minute, deps.snapshotStorage, 6379, deps.podManager, deps.clientFactory)
	return c, deps
}

// Returns the fake client for the pod the database is (or was last) running on.
func podClientFor(t *testing.T, c *Controller, d *testDeps, id string) *fakePodClient {
	t.Helper()
	db, ok := c.databases.Load(id)
	require.True(t, ok, "database doesn't exist for the controller")
	require.NotNil(t, db.Pod, "database %s has no pod", id)
	return d.clientFactory.clients[db.Pod().IP()]
}

func TestController_CreateDatabase(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(time.Minute, 1)

	id, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	client := podClientFor(t, c, d, id)
	require.Len(t, client.creates, 1)
	assert.Equal(t, id, client.creates[0].DatabaseId)
	assert.Equal(t, d.clientFactory.opened, d.clientFactory.closed, "every connection should be closed")
}

func TestController_CreateDatabase_NoPods(t *testing.T) {
	c, _ := newTestController(time.Minute, 0)

	_, _, err := c.CreateDatabase(t.Context(), testMaxResources)
	assert.ErrorIs(t, err, core.ErrNoAvailablePods)
	assert.Empty(t, c.GetAllDatabaseIDs())
}

func TestController_PauseAndResumeDatabase(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(time.Minute, 2)

	id, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	firstClient := podClientFor(t, c, d, id)

	assert.Equal(t, d.podManager.deleted, 0)
	require.NoError(t, c.PauseDatabase(ctx, id))
	require.Len(t, firstClient.stops, 1)
	assert.True(t, firstClient.stops[0].Save, "pause should save a snapshot")
	assert.Equal(t, d.podManager.deleted, 1, "Pausing should increase the number of deleted pods")

	assert.ErrorIs(t, c.PauseDatabase(ctx, id), core.ErrDatabaseAlreadyPaused)
	assert.Equal(t, d.podManager.deleted, 1, "Pausing a paused db shouldn't increasing the number of deleted pods")

	require.NoError(t, c.ResumeDatabase(ctx, id))
	secondClient := podClientFor(t, c, d, id)
	require.Len(t, secondClient.resumes, 1)
	assert.Equal(t, id, secondClient.resumes[0].DatabaseId)

	assert.ErrorIs(t, c.ResumeDatabase(ctx, id), core.ErrDatabaseAlreadyActive)
	assert.Equal(t, d.clientFactory.opened, d.clientFactory.closed, "every connection should be closed")
}

func TestController_DeleteRunningDatabase(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(time.Minute, 1)

	id, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	client := podClientFor(t, c, d, id)

	assert.Equal(t, d.podManager.deleted, 0)
	require.NoError(t, c.DeleteDatabase(ctx, id))

	require.Len(t, client.stops, 1)
	assert.False(t, client.stops[0].Save, "delete should not save a snapshot")
	assert.Equal(t, []string{id}, d.snapshotStorage.deleted)
	assert.Equal(t, d.podManager.deleted, 1)

}

func TestController_DeletePausedDatabase(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(time.Minute, 1)

	id, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	client := podClientFor(t, c, d, id)
	require.NoError(t, c.PauseDatabase(ctx, id))

	require.NoError(t, c.DeleteDatabase(ctx, id))

	assert.Len(t, client.stops, 1, "a paused database should not be stopped again")
	assert.Equal(t, []string{id}, d.snapshotStorage.deleted)
}

func TestController_UnknownDatabase(t *testing.T) {
	ctx := t.Context()
	c, _ := newTestController(time.Minute, 1)

	assert.ErrorIs(t, c.PauseDatabase(ctx, "missing"), core.ErrDatabaseNotFound)
	assert.ErrorIs(t, c.ResumeDatabase(ctx, "missing"), core.ErrDatabaseNotFound)
	assert.ErrorIs(t, c.DeleteDatabase(ctx, "missing"), core.ErrDatabaseNotFound)
	assert.ErrorIs(t, c.RecordDatabaseActivity("missing"), core.ErrDatabaseNotFound)
	_, err := c.RouteDatabase(ctx, "missing", "pw")
	assert.ErrorIs(t, err, core.ErrDatabaseNotFound)
}

func TestController_GetAllDatabaseIDs(t *testing.T) {
	ctx := t.Context()
	c, _ := newTestController(time.Minute, 2)

	id1, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	id2, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	assert.ElementsMatch(t, []string{id1, id2}, c.GetAllDatabaseIDs())
}

func TestController_RouteDatabase(t *testing.T) {
	ctx := t.Context()
	c, _ := newTestController(time.Minute, 2)

	id, pw, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	require.NotEqual(t, "", id)
	require.NotEqual(t, "", pw)

	addr, err := c.RouteDatabase(ctx, id, pw)
	require.NoError(t, err)
	assert.Equal(t, "10.0.0.1:6379", addr)

	// Wrong PW
	addr, err = c.RouteDatabase(ctx, id, "wrong")
	require.ErrorIs(t, ErrDatabaseWrongAuth, err)

	// Routing to a paused database resumes it on a new pod.
	require.NoError(t, c.PauseDatabase(ctx, id))
	addr, err = c.RouteDatabase(ctx, id, pw)
	require.NoError(t, err)
	assert.Equal(t, "10.0.0.2:6379", addr)
}

func TestController_ReapIdleDatabases(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(-time.Second, 2)

	idleDB, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)
	require.NoError(t, c.RecordDatabaseActivity(idleDB))
	idleClient := podClientFor(t, c, d, idleDB)

	unusedDB, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	require.NoError(t, c.PauseDatabase(ctx, unusedDB))

	c.reapIdleDatabases(ctx)

	require.Len(t, idleClient.stops, 1)
	assert.True(t, idleClient.stops[0].Save)
}

func TestController_TestClaimWarmPodClient(t *testing.T) {
	ctx := t.Context()
	c, d := newTestController(-time.Second, 2)

	pod, client, close, err := c.ClaimWarmPodClient(ctx, testMaxResources)
	require.NoError(t, err)
	defer close()

	require.Equal(t, "pod-1", pod.Name())
	require.Equal(t, d.clientFactory.clients[pod.IP()], client, "client should be connected to the pods IP")
	assert.Equal(t, 1, d.clientFactory.opened)
}

func TestController_TestGettingDatabaseStatus(t *testing.T) {
	ctx := t.Context()
	c, _ := newTestController(-time.Second, 2)

	databaseID, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	status, err := c.GetDatabaseStatus(ctx, databaseID)

	assert.True(t, status.Running)
	assert.NotNil(t, status.UsedPodResources)
	assert.NotNil(t, status.MaxPodResources)

	require.NoError(t, c.PauseDatabase(ctx, databaseID))

	status, err = c.GetDatabaseStatus(ctx, databaseID)

	assert.False(t, status.Running)
	assert.Nil(t, status.UsedPodResources)
	assert.Nil(t, status.MaxPodResources)

	require.NoError(t, c.DeleteDatabase(ctx, databaseID))

	status, err = c.GetDatabaseStatus(ctx, databaseID)

	assert.Error(t, err)
	assert.Nil(t, status)
}

func TestController_TestGettingAllDatabaseStatuses(t *testing.T) {
	ctx := t.Context()
	c, _ := newTestController(-time.Second, 3)

	db1, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	db2, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	db3, _, err := c.CreateDatabase(ctx, testMaxResources)
	require.NoError(t, err)

	require.NoError(t, c.PauseDatabase(ctx, db3))

	statuses, err := c.GetAllDatabaseStatuses(ctx)

	assert.Equal(t, 3, len(statuses))
	assert.True(t, statuses[db1].Running)
	assert.True(t, statuses[db2].Running)
	assert.False(t, statuses[db3].Running)
}
