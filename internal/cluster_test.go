package wsgw

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"wsgw/internal/appclient"
	"wsgw/internal/config"
	"wsgw/internal/contract"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestCluster returns the cluster support of the instance "me:1", without its heartbeat and sweeper.
func newTestCluster(t *testing.T, app *appclient.Client) (*ClusterSupport, *miniredis.Miniredis) {
	store := miniredis.RunT(t)
	return newTestInstance(t, store, "me:1", app), store
}

func newTestInstance(t *testing.T, store *miniredis.Miniredis, addr string, app *appclient.Client) *ClusterSupport {
	cluster := NewClusterSupport(config.Config{
		InstanceAddr:    addr,
		ValkeyURL:       "redis://" + store.Addr(),
		MaxIdleAppConns: 1,
		Push:            testSettings,
	}, app)
	t.Cleanup(cluster.client.Close)
	return cluster
}

func pushThrough(cluster *ClusterSupport, connId string) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.POST(fmt.Sprintf("%s/:%s", contract.MessagePath, contract.ConnIdPathParamName), pushHandler(newTestConnections(testSettings), 1024, cluster))
	return post(engine, contract.MessagePath+"/"+connId)
}

// The app gets the owner's answer as it is, so that it is told to slow down, whichever instance it pushes through.
func TestOwnersAnswerIsPassedOn(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusGone, http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if status == http.StatusServiceUnavailable {
					w.Header().Set("Retry-After", "7")
				}
				w.WriteHeader(status)
			}))
			defer owner.Close()
			cluster, store := newTestCluster(t, nil)
			require.NoError(t, store.Set(keyOwner+"c1", strings.TrimPrefix(owner.URL, "http://")+"/run1"))

			answer := pushThrough(cluster, "c1")

			require.Equal(t, status, answer.Code)
			if status == http.StatusServiceUnavailable {
				require.Equal(t, "7", answer.Header().Get("Retry-After"))
			}
		})
	}
}

// An owner that can't be reached may be back soon: 502, and its entry stays.
func TestPushToAnUnreachableOwner(t *testing.T) {
	owner := httptest.NewServer(http.NotFoundHandler())
	owner.Close()
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, store.Set(keyOwner+"c1", strings.TrimPrefix(owner.URL, "http://")+"/run1"))

	require.Equal(t, http.StatusBadGateway, pushThrough(cluster, "c1").Code)
	require.True(t, store.Exists(keyOwner+"c1"))
}

func TestStaleEntryOfThisInstanceIsCleanedUp(t *testing.T) {
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(context.Background(), "c1"))

	require.Equal(t, http.StatusGone, pushThrough(cluster, "c1").Code)
	require.False(t, store.Exists(keyOwner+"c1"))
}

// The sweeper tells the app about the connections of an instance without a heartbeat, and leaves the others alone.
func TestSweeperReapsDeadOwners(t *testing.T) {
	var notified []string
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		notified = append(notified, r.Method+" "+r.URL.Path)
	}))
	defer app.Close()
	cluster, store := newTestCluster(t, appclient.New(app.URL, app.Client()))
	for connId, owner := range map[string]string{"c1": "dead:1/run1", "c2": "alive:1/run1"} {
		require.NoError(t, store.Set(keyOwner+connId, owner))
		_, err := store.SAdd(keyConnsByOwner+owner, connId)
		require.NoError(t, err)
	}
	require.NoError(t, store.Set(keyHeartbeat+"alive:1/run1", "0"))

	cluster.sweepOnce(context.Background())

	require.Equal(t, []string{"POST /ws/disconnected/c1"}, notified)
	require.False(t, store.Exists(keyOwner+"c1"))
	require.False(t, store.Exists(keyConnsByOwner+"dead:1/run1"))
	require.True(t, store.Exists(keyOwner+"c2"))
	require.False(t, store.Exists(keySweepLock))
}

// A crashed instance that is back at the same address is another owner: its heartbeat doesn't keep the connections of
// the previous run alive.
func TestSweeperReapsThePreviousRun(t *testing.T) {
	var notified []string
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		notified = append(notified, r.Method+" "+r.URL.Path)
	}))
	defer app.Close()
	ctx := context.Background()
	store := miniredis.RunT(t)
	previous := newTestInstance(t, store, "me:1", nil)
	require.NoError(t, previous.writeHeartbeat(ctx))
	require.NoError(t, previous.registerConnection(ctx, "c1"))

	restarted := newTestInstance(t, store, "me:1", appclient.New(app.URL, app.Client()))
	store.FastForward(heartbeatTTL)
	require.NoError(t, restarted.writeHeartbeat(ctx))
	require.NoError(t, restarted.registerConnection(ctx, "c2"))

	// The app is told that the connection is gone, but it is left to the sweeper, which sends the notification.
	require.Equal(t, http.StatusGone, pushThrough(restarted, "c1").Code)

	restarted.sweepOnce(ctx)

	require.Equal(t, []string{"POST /ws/disconnected/c1"}, notified)
	require.False(t, store.Exists(keyOwner+"c1"))
	require.True(t, store.Exists(keyOwner+"c2"))
}

// requireRegistered checks that exactly these connections are registered for the instance.
func requireRegistered(t *testing.T, cluster *ClusterSupport, store *miniredis.Miniredis, connIds ...string) {
	t.Helper()
	var persisted []string
	if store.Exists(keyConnsByOwner + cluster.myId) {
		var err error
		persisted, err = store.SMembers(keyConnsByOwner + cluster.myId)
		require.NoError(t, err)
	}
	require.ElementsMatch(t, connIds, persisted)

	var owned []string
	for _, key := range store.Keys() {
		if connId, ok := strings.CutPrefix(key, keyOwner); ok {
			owner, err := store.Get(key)
			require.NoError(t, err)
			if owner == cluster.myId {
				owned = append(owned, connId)
			}
		}
	}
	require.ElementsMatch(t, connIds, owned)
}

func TestReconcileRemovesWhatAFailedDeregistrationLeft(t *testing.T) {
	ctx := context.Background()
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(ctx, "c1"))
	require.NoError(t, cluster.registerConnection(ctx, "c2"))
	store.SetError("down")
	require.Error(t, cluster.deregisterConnection(ctx, "c1"))
	require.Error(t, cluster.reconcile(ctx))
	store.SetError("")
	requireRegistered(t, cluster, store, "c1", "c2")

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, "c2")
}

func TestReconcileMakesUpForAFailedRegistration(t *testing.T) {
	ctx := context.Background()
	cluster, store := newTestCluster(t, nil)
	store.SetError("down")
	require.Error(t, cluster.registerConnection(ctx, "c1"))
	store.SetError("")

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, "c1")
}

// The heartbeat has to be back, too: otherwise, a sweeper would reap the connections.
func TestReconcileAfterValkeyLostItsData(t *testing.T) {
	ctx := context.Background()
	cluster, store := newTestCluster(t, nil)
	var connIds []string
	for i := range 2*reconcileBatchSize + 1 {
		connId := fmt.Sprintf("c%d", i)
		connIds = append(connIds, connId)
		require.NoError(t, cluster.registerConnection(ctx, contract.ConnectionID(connId)))
	}
	store.FlushAll()

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, connIds...)
	require.True(t, store.Exists(keyHeartbeat+cluster.myId))
}

func TestReconcileRestoresAMissingOwnerKey(t *testing.T) {
	ctx := context.Background()
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(ctx, "c1"))
	require.NoError(t, cluster.registerConnection(ctx, "c2"))
	store.Del(keyOwner + "c1")

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, "c1", "c2")
}

// While the entries are being reconciled, some connections come and go, and others stay. Only the latter end up registered.
func TestReconcileWhileConnectionsComeAndGo(t *testing.T) {
	ctx := context.Background()
	cluster, store := newTestCluster(t, nil)
	var workers sync.WaitGroup
	var staying []string
	for worker := range 8 {
		stays := fmt.Sprintf("stays-%d", worker)
		staying = append(staying, stays)
		workers.Go(func() {
			assert.NoError(t, cluster.registerConnection(ctx, contract.ConnectionID(stays)))
			for i := range 50 {
				goes := contract.ConnectionID(fmt.Sprintf("goes-%d-%d", worker, i))
				assert.NoError(t, cluster.registerConnection(ctx, goes))
				assert.NoError(t, cluster.deregisterConnection(ctx, goes))
			}
		})
	}
	working, workersDone := context.WithCancel(ctx)
	go func() {
		workers.Wait()
		workersDone()
	}()
	for working.Err() == nil {
		store.FlushAll()
		require.NoError(t, cluster.reconcile(ctx))
	}

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, staying...)
}
