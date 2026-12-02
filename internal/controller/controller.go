package controller

import (
	"burstkv/internal/controller/database"
	"burstkv/internal/controller/pod"
	"burstkv/internal/core"
	"burstkv/internal/core/database_status"
	"burstkv/internal/core/pod_resources"
	"burstkv/internal/db_pod/db_pod_pb"
	"burstkv/internal/utils"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
)

const DB_ID_LENGTH = 8
const DB_PW_LENGTH = 16
const DEFAULT_MAX_POD_MEM = 64 // MiB
const DEFAULT_MAX_POD_CPU = 50 // mCPU

type PodManager interface {
	ClaimWarmPod(ctx context.Context, maxResources *pod_resources.PodResources) (*pod.Pod, error)
	DeletePod(ctx context.Context, podName string) error
	NumberOfWarmPods(ctx context.Context) (int, error)
	PodMaxResources(ctx context.Context, podName string) (*pod_resources.PodResources, error)
	PodUsedResources(ctx context.Context, podName string) (*pod_resources.PodResources, error)
	ResizePod(ctx context.Context, podName string, res *pod_resources.PodResources) error
}

type PodGRPCClientFactory interface {
	NewConnectedClient(databasePodIP string) (db_pod_pb.DBPodClient, func() error, error)
}

const SNAPSHOT_UPLOAD_URL_EXPIRY = 5 * time.Minute

type SnapshotStorage interface {
	StorageURL() string
	DeleteSnapshot(ctx context.Context, databaseID string) error
	PresignedPutURL(ctx context.Context, databaseID string, expiry time.Duration) (string, error)
	PresignedGetURL(ctx context.Context, databaseID string, expiry time.Duration) (string, error)
}

type Controller struct {
	idleLimit          time.Duration
	ReaperTimeInterval time.Duration
	podManager         PodManager
	grpcClientFactory  PodGRPCClientFactory
	databases          *xsync.Map[string, *database.Database] // databaseID -> Database
	snapShotstorage    SnapshotStorage
	podRedisPort       int // Port that the Redis server listens on within a DB Pod
}

// Creates a new DBManager with the given runtime and idle limit
func NewController(
	idleLimit time.Duration,
	reaperInterval time.Duration,
	snapshotStorage SnapshotStorage,
	proxyPort int,
	podManager PodManager,
	grpcClientFactory PodGRPCClientFactory) *Controller {
	return &Controller{
		idleLimit:          idleLimit,
		ReaperTimeInterval: reaperInterval,
		podManager:         podManager,
		grpcClientFactory:  grpcClientFactory,
		databases:          xsync.NewMap[string, *database.Database](),
		snapShotstorage:    snapshotStorage,
		podRedisPort:       proxyPort,
	}
}

type ControllerConfig struct {
	StorageURL     string
	ProxyPort      int
	IdleLimit      int // In seconds
	ReaperInterval int // In seconds
}

func (c *Controller) GetConfig(ctx context.Context) (*ControllerConfig, error) {

	return &ControllerConfig{
		StorageURL:     c.snapShotstorage.StorageURL(),
		ProxyPort:      c.podRedisPort,
		IdleLimit:      int(c.idleLimit.Seconds()),
		ReaperInterval: int(c.ReaperTimeInterval.Seconds()),
	}, nil

}

type ControllerStatus struct {
	NumDatabases     int
	NumPodsAvailable int
}

func (c *Controller) GetStatus(ctx context.Context) (*ControllerStatus, error) {
	nPods, err := c.podManager.NumberOfWarmPods(ctx)

	if err != nil {
		return nil, err
	}

	return &ControllerStatus{
		NumDatabases:     c.databases.Size(),
		NumPodsAvailable: nPods,
	}, nil
}

type UpdateControllerParams struct {
	IdleLimit      time.Duration
	ReaperInterval time.Duration
}

func (c *Controller) UpdateController(ctx context.Context, updateParams UpdateControllerParams) error {
	idleLimit := updateParams.IdleLimit
	if idleLimit != 0 {
		if idleLimit < 0 {
			return errors.New("Idle limit cannot be negative")
		}
		c.idleLimit = idleLimit
	}

	ReaperInterval := updateParams.ReaperInterval
	if ReaperInterval != 0 {
		if ReaperInterval < 0 {
			return errors.New("Reaper interval cannot be negative")
		}
		c.ReaperTimeInterval = ReaperInterval
	}

	return nil
}

// Returns a list of all database IDs managed by this DBManager.
func (c *Controller) GetAllDatabaseIDs() []string {
	ids := make([]string, 0, c.databases.Size())
	for id := range c.databases.All() {
		ids = append(ids, id)
	}
	return ids
}

// Deletes the database with the given ID.
// Returns ErrDatabaseNotFound if the database does not exist.
func (c *Controller) DeleteDatabase(ctx context.Context, databaseID string) error {
	foundDB, exists := c.databases.Load(databaseID)

	if !exists {
		return core.ErrDatabaseNotFound
	}

	foundDB.Lock()
	defer foundDB.Unlock()

	if foundDB.IsDeleted() {
		return core.ErrDatabaseNotFound
	}

	if foundDB.IsRunning() {
		if err := c.stopDatabase(ctx, foundDB, false); err != nil {
			return err
		}
	}

	if err := c.snapShotstorage.DeleteSnapshot(ctx, databaseID); err != nil {
		log.Printf("Error occured when deleting a snapshot %v", err)
	}

	foundDB.SetIsDeleted(true)
	c.databases.Delete(databaseID)

	return nil
}

// Deletes all databases managed by this DBManager.
func (c *Controller) DeleteAllDatabases(ctx context.Context) error {
	for id := range c.databases.All() {
		err := c.DeleteDatabase(ctx, id)
		if err != nil {
			return err
		}
	}
	return nil
}

type UpdateDatabaseOptions struct {
	MaxResources *pod_resources.PodResources
}

func (c *Controller) UpdateDatabase(ctx context.Context, databaseID string, updateParams *UpdateDatabaseOptions) error {
	if updateParams == nil {
		return errors.New("Update parameters cannot be nil")
	}

	db, exists := c.databases.Load(databaseID)

	if !exists {
		return core.ErrDatabaseNotFound
	}

	if updateParams.MaxResources != nil {
		err := c.podManager.ResizePod(ctx, db.Pod().Name(), updateParams.MaxResources)
		if err != nil {
			return err
		}
	}

	return nil
}

// Pauses the database with the given ID.
// Returns ErrDatabaseNotFound if the database does not exist or ErrDatabaseAlreadyPaused if the database is already paused.
func (c *Controller) PauseDatabase(ctx context.Context, databaseID string) error {
	foundDB, exists := c.databases.Load(databaseID)
	if !exists {
		return core.ErrDatabaseNotFound
	}
	foundDB.Lock()
	defer foundDB.Unlock()

	if foundDB.IsDeleted() {
		return core.ErrDatabaseNotFound
	}

	if !foundDB.IsRunning() {
		return core.ErrDatabaseAlreadyPaused
	}
	return c.stopDatabase(ctx, foundDB, true)
}

func (c *Controller) stopDatabase(ctx context.Context, foundDB *database.Database, save bool) error {
	client, close, err := c.grpcClientFactory.NewConnectedClient(foundDB.Pod().IP())
	if err != nil {
		return err
	}
	defer close()

	_, err = client.Stop(ctx, &db_pod_pb.StopRequest{Save: save})

	if err != nil {
		return err
	}

	if err := c.podManager.DeletePod(ctx, foundDB.Pod().Name()); err != nil {
		return err
	}

	foundDB.SetPod(nil)
	return nil
}

// Resumes the database with the given ID.
// Returns ErrDatabaseNotFound if the database does not exist or ErrDatabaseAlreadyActive if the database is already active.
func (c *Controller) ResumeDatabase(ctx context.Context, databaseID string) error {
	foundDB, exists := c.databases.Load(databaseID)

	if !exists {
		return core.ErrDatabaseNotFound
	}

	foundDB.Lock()
	defer foundDB.Unlock()

	if foundDB.IsRunning() {
		return core.ErrDatabaseAlreadyActive
	}

	return c.resumeDatabaseHelper(ctx, foundDB)
}

func (c *Controller) resumeDatabaseHelper(ctx context.Context, DB *database.Database) error {
	if DB.IsDeleted() {
		return core.ErrDatabaseNotFound
	}

	claimedPod, podClient, close, err := c.ClaimWarmPodClient(ctx, DB.MaxPodResources())
	if err != nil {
		return err
	}
	defer close()

	getUrl, err := c.snapShotstorage.PresignedGetURL(ctx, DB.ID(), 5*time.Minute)
	if err != nil {
		return err
	}

	_, err = podClient.ResumeDatabase(ctx, &db_pod_pb.ResumeDatabaseRequest{DatabaseId: DB.ID(), Password: DB.Password(), GetUrl: getUrl})

	if err != nil {
		return err
	}

	DB.SetPod(claimedPod)
	DB.RefreshStartTime()
	return nil
}

// Creates a new database and returns the new database ID and password
func (c *Controller) CreateDatabase(ctx context.Context, maxResources *pod_resources.PodResources) (string, string, error) {
	newDatabaseID := utils.RandomString(DB_ID_LENGTH)
	newDatabasePassword := utils.RandomString(DB_PW_LENGTH)
	if maxResources == nil {
		maxResources = &pod_resources.PodResources{
			Memory: DEFAULT_MAX_POD_MEM,
			Cpu:    DEFAULT_MAX_POD_CPU,
		}
	}

	newDB := database.NewDatabase(newDatabaseID, newDatabasePassword, maxResources)

	claimedPod, podClient, close, err := c.ClaimWarmPodClient(ctx, maxResources)
	if err != nil {
		return "", "", err
	}
	defer close()

	_, err = podClient.CreateDatabase(ctx, &db_pod_pb.CreateDatabaseRequest{DatabaseId: newDatabaseID, Password: newDatabasePassword})

	if err != nil {
		return "", "", err
	}

	newDB.SetPod(claimedPod)
	newDB.RefreshStartTime()
	c.databases.Store(newDatabaseID, newDB)
	return newDatabaseID, newDatabasePassword, nil
}

func (c *Controller) ClaimWarmPodClient(ctx context.Context, maxResources *pod_resources.PodResources) (*pod.Pod, db_pod_pb.DBPodClient, func() error, error) {
	claimedPod, err := c.podManager.ClaimWarmPod(ctx, maxResources)
	if err != nil {
		return nil, nil, nil, err
	}

	client, close, err := c.grpcClientFactory.NewConnectedClient(claimedPod.IP())
	if err != nil {
		c.podManager.DeletePod(ctx, claimedPod.Name())
		return nil, nil, nil, err
	}

	return claimedPod, client, close, nil
}

func (c *Controller) MigrateDatabase(ctx context.Context, databaseID string) error {
	primaryDB, ok := c.databases.Load(databaseID)
	if !ok {
		return core.ErrDatabaseNotFound
	}
	primaryDB.Lock()
	defer primaryDB.Unlock()

	if primaryDB.IsDeleted() {
		return core.ErrDatabaseNotFound
	}

	// Find a warm pod for the replica
	replicaPod, err := c.podManager.ClaimWarmPod(ctx, primaryDB.MaxPodResources())
	if err != nil {
		return err
	}

	// Replicate
	replicaClient, closeReplica, err := c.grpcClientFactory.NewConnectedClient(replicaPod.IP())
	if err != nil {
		return err
	}
	defer closeReplica()

	primaryAddress := net.JoinHostPort(primaryDB.Pod().IP(), strconv.Itoa(c.podRedisPort))
	_, err = replicaClient.ReplicateDatabase(ctx, &db_pod_pb.ReplicateDatabaseRequest{DatabaseId: databaseID, Password: primaryDB.Password(), MasterAddress: primaryAddress})
	if err != nil {
		return err
	}

	// Migrate
	primaryClient, closePrimary, err := c.grpcClientFactory.NewConnectedClient(primaryDB.Pod().IP())
	if err != nil {
		return err
	}
	defer closePrimary()

	replicaAddress := net.JoinHostPort(replicaPod.IP(), strconv.Itoa(c.podRedisPort))
	_, err = primaryClient.MigrateDatabase(ctx, &db_pod_pb.MigrateDatabaseRequest{ReplicaAddress: replicaAddress})
	if err != nil {
		return err
	}

	// Shutdown primary
	err = c.stopDatabase(ctx, primaryDB, false)
	if err != nil {
		return err
	}

	primaryDB.SetPod(replicaPod)
	return nil
}

func (c *Controller) reapIdleDatabases(ctx context.Context) {
	for _, db := range c.databases.All() {
		if db.IsRunning() && db.IsIdle(c.idleLimit)  {
			err := c.PauseDatabase(ctx, db.ID())
			if err != nil {
				fmt.Printf("Error pausing idle database %s: %v\n", db.ID(), err)
			}
		}
	}
}

func (c *Controller) StartIdleDatabaseReaper(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.ReaperTimeInterval):
				c.reapIdleDatabases(ctx)
			}
		}
	}()
}

// Routes a database to it's pod address. Context should be timed
func (c *Controller) RouteDatabase(ctx context.Context, databaseID string, password string) (string, error) {
	foundDB, exists := c.databases.Load(databaseID)
	if !exists {
		return "", core.ErrDatabaseNotFound
	}

	foundDB.Lock()
	defer foundDB.Unlock()

	if foundDB.IsDeleted() {
		return "", core.ErrDatabaseNotFound
	}

	if foundDB.Password() != password {
		return "", ErrDatabaseWrongAuth
	}

	if !foundDB.IsRunning() {
		if err := c.resumeDatabaseHelper(ctx, foundDB); err != nil {
			return "", err
		}
	}

	return fmt.Sprintf("%s:%d", foundDB.Pod().IP(), c.podRedisPort), nil
}

// Returns a short-lived presigned URL for uploading the database's snapshot.
// Only the pod currently assigned to the database (identified by callerIP) may request one.
func (c *Controller) SnapshotPutURL(ctx context.Context, databaseID string, callerIP string) (string, error) {
	db, exists := c.databases.Load(databaseID)
	if !exists || db.IsDeleted() {
		return "", core.ErrDatabaseNotFound
	}

	if !db.IsRunning() {
		return "", core.ErrDatabasePaused
	}

	if db.Pod().IP() != callerIP {
		return "", ErrCallerNotAssignedPod
	}

	return c.snapShotstorage.PresignedPutURL(ctx, databaseID, SNAPSHOT_UPLOAD_URL_EXPIRY)
}

func (c *Controller) RecordDatabaseActivity(databaseID string) error {
	database, exists := c.databases.Load(databaseID)
	if !exists {
		return core.ErrDatabaseNotFound
	}
	database.RecordActivity()
	return nil
}

func (c *Controller) StopAllWorkers() error {
	return nil // Implement me
}

func (c *Controller) GetDatabaseStatus(ctx context.Context, databaseID string) (*database_status.DatabaseStatus, error) {
	db, exists := c.databases.Load(databaseID)

	if !exists {
		return nil, core.ErrDatabaseNotFound
	}

	running := db.IsRunning()
	var maxResources *pod_resources.PodResources = nil
	var usedResources *pod_resources.PodResources = nil

	if running {
		podName := db.Pod().Name()

		var err error
		maxResources, err = c.podManager.PodMaxResources(ctx, podName)
		if err != nil {
			return nil, err
		}
		usedResources, err = c.podManager.PodUsedResources(ctx, podName)
		if err != nil {
			return nil, err
		}
	}

	var podName string = "N/A"
	if running {
		podName = db.Pod().Name()
	}

	return &database_status.DatabaseStatus{
		Running:            running,
		PodName:            podName,
		MaxPodResources:    maxResources,
		UsedPodResources:   usedResources,
		LatestActivityTime: db.LatestActivityTime(),
		CreatedTime:        db.LatestStartTime(),
	}, nil
}

func (c *Controller) GetAllDatabaseStatuses(ctx context.Context) (map[string]*database_status.DatabaseStatus, error) {
	res := make(map[string]*database_status.DatabaseStatus, c.databases.Size())

	for id := range c.databases.All() {
		status, err := c.GetDatabaseStatus(ctx, id)

		if err != nil {
			return nil, err
		}

		res[id] = status
	}
	return res, nil
}

func (c *Controller) GetDatabaseAuthToken(ctx context.Context, databaseID string) (string, error) {
	foundDB, exists := c.databases.Load(databaseID)

	if !exists {
		return "", core.ErrDatabaseNotFound
	}

	return fmt.Sprintf("%s_%s", foundDB.ID(), foundDB.Password()), nil
}
