package wsgw

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"wsgw/internal/appclient"
	"wsgw/internal/config"
	"wsgw/internal/contract"
	"wsgw/test/metricstest"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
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
		Cluster:         config.DefaultClusterSettings,
	}, app)
	t.Cleanup(cluster.client.Close)
	return cluster
}

// pushThrough pushes to the connection through the instance, as the app would. Cancel ctx to simulate that the app
// gives up.
func pushThrough(ctx context.Context, cluster *ClusterSupport, connId string) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.POST(fmt.Sprintf("%s/:%s", contract.MessagePath, contract.ConnIdPathParamName), pushHandler(newTestConnections(testSettings), 1024, cluster))
	answer := httptest.NewRecorder()
	engine.ServeHTTP(answer, httptest.NewRequestWithContext(ctx, http.MethodPost, contract.MessagePath+"/"+connId, strings.NewReader("hello")))
	return answer
}

// requireForwarded checks how the only push was counted: as a forwarded request, and among the pushes.
func requireForwarded(t *testing.T, metrics metricstest.Metrics, forward forwardOutcome, push pushOutcome) {
	t.Helper()
	require.Equal(t, map[string]int64{"/message " + string(forward): 1}, metrics.ByTag(t, "wsgw.cluster.forwards", "path", "outcome"))
	require.Equal(t, map[string]int64{string(push): 1}, metrics.ByTag(t, "wsgw.push.attempts", "outcome"))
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
			metrics := metricstest.Collect(t)
			cluster, store := newTestCluster(t, nil)
			require.NoError(t, store.Set(keyOwner+"c1", strings.TrimPrefix(owner.URL, "http://")+"/run1"))

			answer := pushThrough(context.Background(), cluster, "c1")

			require.Equal(t, status, answer.Code)
			if status == http.StatusServiceUnavailable {
				require.Equal(t, "7", answer.Header().Get("Retry-After"))
			}
			requireForwarded(t, metrics, forwardAnswered, pushForwarded)
		})
	}
}

// An owner that can't be reached may be back soon: 502, and its entry stays.
func TestPushFailsButTheEntryStaysWhenTheOwnerIsUnreachable(t *testing.T) {
	owner := httptest.NewServer(http.NotFoundHandler())
	owner.Close()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, store.Set(keyOwner+"c1", strings.TrimPrefix(owner.URL, "http://")+"/run1"))

	require.Equal(t, http.StatusBadGateway, pushThrough(context.Background(), cluster, "c1").Code)
	require.True(t, store.Exists(keyOwner+"c1"))
	requireForwarded(t, metrics, forwardOwnerUnreachable, pushForwardingFailed)
}

func TestPushFailsWhenTheOwnerCannotBeLookedUp(t *testing.T) {
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	store.SetError("down")

	require.Equal(t, http.StatusInternalServerError, pushThrough(context.Background(), cluster, "c1").Code)
	requireForwarded(t, metrics, forwardOwnerLookupFailed, pushForwardingFailed)
}

// The app that stops waiting is no sign of a problem with the owner.
func TestForwardedPushIsCountedAsCanceledWhenTheAppGivesUp(t *testing.T) {
	pushArrived := make(chan struct{})
	owner := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // only after this does the server notice that the forwarder hangs up
		close(pushArrived)
		<-r.Context().Done() // never answers
	}))
	defer owner.Close()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, store.Set(keyOwner+"c1", strings.TrimPrefix(owner.URL, "http://")+"/run1"))

	// The app pushes, and gives up while the owner is still busy with the push.
	appCtx, appGivesUp := context.WithCancel(context.Background())
	defer appGivesUp()
	go func() {
		<-pushArrived
		appGivesUp()
	}()
	pushThrough(appCtx, cluster, "c1")

	require.True(t, store.Exists(keyOwner+"c1"))
	requireForwarded(t, metrics, forwardCanceled, pushCanceled)
}

func TestStaleEntryOfThisInstanceIsCleanedUp(t *testing.T) {
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(context.Background(), "c1"))

	require.Equal(t, http.StatusGone, pushThrough(context.Background(), cluster, "c1").Code)
	require.False(t, store.Exists(keyOwner+"c1"))
	requireForwarded(t, metrics, forwardEntryStale, pushConnectionGone)
}

// registerFor writes the Valkey entries of a connection that ownerId has, without a running instance of that owner.
func registerFor(t *testing.T, store *miniredis.Miniredis, ownerId string, connId string) {
	t.Helper()
	require.NoError(t, store.Set(keyOwner+connId, ownerId))
	_, err := store.SAdd(keyConnsByOwner+ownerId, connId)
	require.NoError(t, err)
}

// The sweeper tells the app about the connections of an instance without a heartbeat, and leaves the others alone.
func TestSweeperReapsDeadOwners(t *testing.T) {
	var notified []string
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		notified = append(notified, r.Method+" "+r.URL.Path)
	}))
	defer app.Close()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, appclient.New(app.URL, app.Client()))
	registerFor(t, store, "dead:1/run1", "c1")
	registerFor(t, store, "alive:1/run1", "c2")
	require.NoError(t, store.Set(keyHeartbeat+"alive:1/run1", "0"))

	cluster.sweepOnce(context.Background())

	require.Equal(t, []string{"POST /ws/disconnected/c1"}, notified)
	require.False(t, store.Exists(keyOwner+"c1"))
	require.False(t, store.Exists(keyConnsByOwner+"dead:1/run1"))
	require.True(t, store.Exists(keyOwner+"c2"))
	require.False(t, store.Exists(keySweepLock))
	require.Equal(t, int64(1), metrics.Count(t, "wsgw.cluster.dead_owners"))
	require.Equal(t, int64(1), metrics.Count(t, "wsgw.cluster.reaped_connections"))
	require.Empty(t, metrics.ByTag(t, "wsgw.cluster.reap.notification_failures", "reason"))
	require.Equal(t, map[string]int64{"ok": 1}, metrics.ByTag(t, "wsgw.cluster.sweep.duration", "outcome"))
}

// The connections are cleaned up even if the app doesn't take the notification.
func TestSweeperReapsWhenTheAppCannotBeNotified(t *testing.T) {
	answering := func(status int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
	}
	unreachable := answering(http.StatusNoContent)
	unreachable.Close()
	appsByNotificationFailure := map[string]*httptest.Server{
		"4xx":         answering(http.StatusUnauthorized),
		"5xx":         answering(http.StatusInternalServerError),
		"unreachable": unreachable,
	}
	for reason, app := range appsByNotificationFailure {
		t.Run(reason, func(t *testing.T) {
			defer app.Close()
			metrics := metricstest.Collect(t)
			cluster, store := newTestCluster(t, appclient.New(app.URL, app.Client()))
			registerFor(t, store, "dead:1/run1", "c1")

			cluster.sweepOnce(context.Background())

			require.False(t, store.Exists(keyOwner+"c1"))
			require.False(t, store.Exists(keyConnsByOwner+"dead:1/run1"))
			require.Equal(t, map[string]int64{reason: 1}, metrics.ByTag(t, "wsgw.cluster.reap.notification_failures", "reason"))
			require.Equal(t, int64(1), metrics.Count(t, "wsgw.cluster.reaped_connections"))
			require.Equal(t, map[string]int64{"ok": 1}, metrics.ByTag(t, "wsgw.cluster.sweep.duration", "outcome"))
		})
	}
}

// If looking up the connections of a dead owner fails, the other dead owners are reaped all the same, and this one in
// the next sweep.
func TestSweeperReapsTheOthersWhenOneDeadOwnerFails(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer app.Close()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, appclient.New(app.URL, app.Client()))
	registerFor(t, store, "dead:1/run1", "c1")
	registerFor(t, store, "dead:2/run1", "c2")
	store.Server().SetPreHook(func(peer *server.Peer, cmd string, args ...string) bool {
		if cmd == "SMEMBERS" && args[0] == keyConnsByOwner+"dead:1/run1" {
			peer.WriteError("temporary failure")
			return true
		}
		return false
	})

	cluster.sweepOnce(context.Background())

	require.True(t, store.Exists(keyOwner+"c1"))
	require.False(t, store.Exists(keyOwner+"c2"))
	require.Equal(t, int64(2), metrics.Count(t, "wsgw.cluster.dead_owners"))
	require.Equal(t, int64(1), metrics.Count(t, "wsgw.cluster.reaped_connections"))
	require.Equal(t, map[string]int64{"error": 1}, metrics.ByTag(t, "wsgw.cluster.sweep.duration", "outcome"))

	store.Server().SetPreHook(nil)
	cluster.sweepOnce(context.Background())

	require.False(t, store.Exists(keyOwner+"c1"))
	require.Equal(t, int64(3), metrics.Count(t, "wsgw.cluster.dead_owners"), "dead:1 is counted each time it is found")
	require.Equal(t, int64(2), metrics.Count(t, "wsgw.cluster.reaped_connections"))
	require.Equal(t, map[string]int64{"error": 1, "ok": 1}, metrics.ByTag(t, "wsgw.cluster.sweep.duration", "outcome"))
}

func TestSweeperBacksOutWhileAnotherInstanceIsSweeping(t *testing.T) {
	metrics := metricstest.Collect(t)
	backingOut, store := newTestCluster(t, nil)
	registerFor(t, store, "dead:1/run1", "c1")

	// Another instance is in the middle of a sweep: it holds the lock.
	require.NoError(t, store.Set(keySweepLock, "sweeping:1/run1"))

	backingOut.sweepOnce(context.Background())

	require.True(t, store.Exists(keyOwner+"c1"))
	require.True(t, store.Exists(keySweepLock))
	require.Empty(t, metrics.ByTag(t, "wsgw.cluster.sweep.duration", "outcome"))
}

// Every live instance has a sweeper. Whichever gets the lock, the app is notified once about each connection.
func TestDeadOwnerIsReapedOnceWhenSeveralInstancesSweep(t *testing.T) {
	var notified []string
	var notifiedMux sync.Mutex
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		notifiedMux.Lock()
		defer notifiedMux.Unlock()
		notified = append(notified, r.URL.Path)
	}))
	defer app.Close()
	metrics := metricstest.Collect(t)
	store := miniredis.RunT(t)
	var expected []string
	for i := range 20 {
		connId := fmt.Sprintf("c%d", i)
		registerFor(t, store, "dead:1/run1", connId)
		expected = append(expected, "/ws/disconnected/"+connId)
	}

	var sweepers sync.WaitGroup
	start := make(chan struct{})
	for i := range 5 {
		sweeping := newTestInstance(t, store, fmt.Sprintf("sweeping:%d", i), appclient.New(app.URL, app.Client()))
		sweepers.Go(func() {
			<-start
			sweeping.sweepOnce(context.Background())
		})
	}
	close(start)
	sweepers.Wait()

	require.ElementsMatch(t, expected, notified)
	require.Empty(t, store.Keys(), "neither entries nor the lock are left")
	require.Equal(t, int64(1), metrics.Count(t, "wsgw.cluster.dead_owners"))
	require.Equal(t, int64(len(expected)), metrics.Count(t, "wsgw.cluster.reaped_connections"))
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

	metrics := metricstest.Collect(t)
	restarted := newTestInstance(t, store, "me:1", appclient.New(app.URL, app.Client()))
	store.FastForward(config.DefaultClusterSettings.HeartbeatTTL)
	require.NoError(t, restarted.writeHeartbeat(ctx))
	require.NoError(t, restarted.registerConnection(ctx, "c2"))

	// The app is told that the connection is gone, but it is left to the sweeper, which sends the notification.
	require.Equal(t, http.StatusGone, pushThrough(ctx, restarted, "c1").Code)
	requireForwarded(t, metrics, forwardConnectionGone, pushConnectionGone)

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
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(ctx, "c1"))
	require.NoError(t, cluster.registerConnection(ctx, "c2"))
	store.SetError("down")
	require.Error(t, cluster.deregisterConnection(ctx, "c1"))
	cluster.reconcileOnce(ctx)
	store.SetError("")
	requireRegistered(t, cluster, store, "c1", "c2")
	require.Equal(t, map[string]int64{"deregister": 1}, metrics.ByTag(t, "wsgw.cluster.registration_failures", "operation"))
	require.Equal(t, map[string]int64{"error": 1}, metrics.ByTag(t, "wsgw.cluster.reconcile.duration", "outcome"))
	require.Empty(t, metrics.ByTag(t, "wsgw.cluster.reconciled_connections", "correction"))

	cluster.reconcileOnce(ctx)

	requireRegistered(t, cluster, store, "c2")
	require.Equal(t, map[string]int64{"error": 1, "ok": 1}, metrics.ByTag(t, "wsgw.cluster.reconcile.duration", "outcome"))
	require.Equal(t, map[string]int64{"removed": 1}, metrics.ByTag(t, "wsgw.cluster.reconciled_connections", "correction"))
}

func TestReconcileMakesUpForAFailedRegistration(t *testing.T) {
	ctx := context.Background()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	store.SetError("down")
	require.Error(t, cluster.registerConnection(ctx, "c1"))
	store.SetError("")

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, "c1")
	require.Equal(t, map[string]int64{"register": 1}, metrics.ByTag(t, "wsgw.cluster.registration_failures", "operation"))
	require.Equal(t, map[string]int64{"registered": 1}, metrics.ByTag(t, "wsgw.cluster.reconciled_connections", "correction"))
}

// The heartbeat has to be back, too: otherwise, a sweeper would reap the connections.
func TestReconcileRestoresEverythingAfterValkeyLostItsData(t *testing.T) {
	ctx := context.Background()
	metrics := metricstest.Collect(t)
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
	require.Equal(t, map[string]int64{"registered": int64(len(connIds))}, metrics.ByTag(t, "wsgw.cluster.reconciled_connections", "correction"))
}

func TestReconcileRestoresAMissingOwnerKey(t *testing.T) {
	ctx := context.Background()
	metrics := metricstest.Collect(t)
	cluster, store := newTestCluster(t, nil)
	require.NoError(t, cluster.registerConnection(ctx, "c1"))
	require.NoError(t, cluster.registerConnection(ctx, "c2"))
	store.Del(keyOwner + "c1")

	require.NoError(t, cluster.reconcile(ctx))

	requireRegistered(t, cluster, store, "c1", "c2")
	require.Equal(t, map[string]int64{"registered": 1}, metrics.ByTag(t, "wsgw.cluster.reconciled_connections", "correction"))
}

// While the entries are being reconciled, some connections come and go, and others stay. Only the latter end up registered.
func TestReconcileKeepsOnlyLiveConnectionsWhileOthersComeAndGo(t *testing.T) {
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
