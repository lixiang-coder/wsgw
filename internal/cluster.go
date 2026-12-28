package wsgw

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"wsgw/internal/appclient"
	"wsgw/internal/config"
	"wsgw/internal/contract"
	"wsgw/pkgs/httppool"
	"wsgw/pkgs/monitoring"

	"github.com/rs/xid"
	"github.com/rs/zerolog"
	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeyotel"
)

// Valkey key layout
//
//   wsgw:owner:{connId}          STRING ownerId            — fast lookup when forwarding
//   wsgw:connections:{ownerId}   SET    connId             — the owner's connections, used by the sweeper
//   wsgw:heartbeat:{ownerId}     STRING ts (TTL)           — owner liveness
//   wsgw:sweeper:lock            STRING holder's ownerId (TTL) — at-most-one sweeper at a time
//
// The owner-string and the entry among the owner's connections are written together via MULTI/EXEC on
// register/deregister. The latter exists so that the sweeper can answer "what does this
// dead owner own?" without scanning every connection record.
//
// ownerId is "host:port/startupId". "host:port" is the address peers use to reach the
// owner over HTTP: the full address (rather than just IP), so multiple instances can
// coexist on one host (the integration tests do this). startupId is different each time
// an instance starts. An instance that crashed and is back at the same address (on
// Kubernetes: the container restarted, the pod kept its IP) is thus a new owner, and the
// connections of its previous run are reaped like those of any other dead owner.

const (
	keyPrefix       = "wsgw:"
	keyOwner        = keyPrefix + "owner:"
	keyConnsByOwner = keyPrefix + "connections:"
	keyHeartbeat    = keyPrefix + "heartbeat:"
	keySweepLock    = keyPrefix + "sweeper:lock"
)

// Tunables. Heartbeat TTL is 3× the heartbeat interval so a single missed write doesn't
// trip the sweeper. Sweeper interval is independent of heartbeat — it sets the upper
// bound on how quickly we discover a dead instance after its heartbeat has expired.
const (
	heartbeatInterval = 5 * time.Second
	heartbeatTTL      = 15 * time.Second
	sweepInterval     = 10 * time.Second
	sweepLockTTL      = 30 * time.Second
	// reconcileInterval bounds how long a wrong registration in Valkey can last. See reconcile.
	reconcileInterval = 10 * time.Second
	// reconcileBatchSize is how many connections one Valkey command of reconcile is about, at most.
	reconcileBatchSize = 500
	// valkeyTimeout bounds the Valkey commands that a client or the app waits for.
	valkeyTimeout = 2 * time.Second
	// peerConnectTimeout is how long reaching the owner may take: a dead one is to be noticed quickly.
	peerConnectTimeout = 2 * time.Second
	// peerAnswerMargin is what the owner gets to answer a push, on top of the longest that the push may wait there.
	peerAnswerMargin = 5 * time.Second
	// reapNotifyTimeout bounds the notification of the app about one connection of a dead owner.
	reapNotifyTimeout = 2 * time.Second
)

var errOwnerNotFound = errors.New("connection owner not found")
var errForwardFailed = errors.New("failed to forward to connection owner")

// ClusterSupport is the cluster-mode glue. When the configured Valkey URL is empty,
// NewClusterSupport returns nil and the surrounding code falls back to single-instance
// behaviour. Otherwise, Start launches the heartbeat, sweeper and reconciler goroutines; Stop tears
// them down and clears this instance's heartbeat key.
type ClusterSupport struct {
	client valkey.Client
	// myId is the ownerId of this instance. See the key layout above.
	myId       string
	httpScheme string
	app        *appclient.Client
	// peerClient sends the requests to the other instances.
	peerClient *http.Client
	// peerAnswerTimeout is how long the owner has to answer a forwarded request.
	peerAnswerTimeout time.Duration
	metrics           clusterMetrics

	// myConns are the connections that should be registered in Valkey for this instance. A connection is here from just
	// before it is registered until it is deregistered, i.e. until the app has been notified of its end: longer than in
	// the registry of wsConnections.
	myConns    map[contract.ConnectionID]struct{}
	myConnsMux sync.Mutex

	stopLoops context.CancelFunc
	wg        sync.WaitGroup
}

// NewClusterSupport returns nil if cluster mode is disabled. The sweeper needs app to tell it about the connections of
// dead instances.
func NewClusterSupport(conf config.Config, app *appclient.Client) *ClusterSupport {
	if len(conf.ValkeyURL) == 0 {
		return nil
	}

	myAddr := conf.InstanceAddr
	if len(myAddr) == 0 {
		ip := os.Getenv("WSGW_INSTANCE_IPADDRESS")
		if len(ip) == 0 {
			// We can't operate in cluster mode without a routable address for ourselves.
			// Treat as misconfiguration and fail loudly at startup.
			panic("WSGW_INSTANCE_ADDR (or WSGW_INSTANCE_IPADDRESS + WSGW_SERVER_PORT) must be set when cluster mode is enabled")
		}
		myAddr = fmt.Sprintf("%s:%d", ip, conf.ServerPort)
	}

	scheme := os.Getenv("WSGW_INSTANCE_PROTOCOL")
	if len(scheme) == 0 {
		scheme = "http"
	}

	parsedURL, err := url.Parse(conf.ValkeyURL)
	if err != nil {
		panic(fmt.Sprintf("invalid WSGW_VALKEY_URL %q: %v", conf.ValkeyURL, err))
	}
	client, err := valkeyotel.NewClient(valkey.ClientOption{
		InitAddress: []string{parsedURL.Host},
		// We use Valkey for cluster coordination state (owner mappings, heartbeats),
		// not as a cache. Client-side caching adds CLIENT TRACKING traffic for no
		// payoff and complicates testing against alternative servers (e.g. miniredis).
		DisableCache: true,
		// We talk to a single Valkey instance, not a Redis Cluster. Disabling cluster
		// autodetection avoids a slot-routing failure in MULTI/EXEC (the owner key
		// and the owner's connections hash to different slots) and matches the current
		// single-Valkey deployment in deploy/k8s/valkey-deployment.yaml.
		ForceSingleClient: true,
	})
	if err != nil {
		panic(fmt.Sprintf("failed to create valkey client for %s: %v", conf.ValkeyURL, err))
	}

	peerClient, err := httppool.NewClient(httppool.Options{
		MaxIdleConns: conf.MaxIdleAppConns,
		MetricPrefix: "wsgw.peer",
		OtelScope:    config.OtelScope,
	})
	if err != nil {
		panic(fmt.Sprintf("failed to create the HTTP client for the other instances: %v", err))
	}

	return &ClusterSupport{
		client:     client,
		myId:       newOwnerId(myAddr),
		httpScheme: scheme,
		app:        app,
		peerClient: peerClient,
		// Not shorter than what a push can take at the owner. Otherwise, the app could be told that a push failed, which
		// is delivered later.
		peerAnswerTimeout: conf.Push.RegistrationWaitTimeout + conf.Push.SendLockTimeout + defaultClientWriteTimeout + peerAnswerMargin,
		metrics:           newClusterMetrics(),
		myConns:           make(map[contract.ConnectionID]struct{}),
		stopLoops:         func() {},
	}
}

func newOwnerId(addr string) string {
	return addr + "/" + xid.New().String()
}

// addrOfOwner returns the address where the peers reach the owner.
func addrOfOwner(ownerId string) string {
	addr, _, _ := strings.Cut(ownerId, "/")
	return addr
}

// Start launches the heartbeat, sweeper and reconciler goroutines. It also writes an initial heartbeat
// synchronously so that any connections registered immediately afterwards are not seen as
// orphans by a fast-moving sweeper on a peer.
func (c *ClusterSupport) Start(ctx context.Context) error {
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster").Str("myId", c.myId).Logger()

	if err := c.writeHeartbeat(ctx); err != nil {
		logger.Error().Err(err).Msg("initial heartbeat failed")
		c.client.Close()
		return err
	}

	loopsCtx, stopLoops := context.WithCancel(ctx)
	c.stopLoops = stopLoops
	c.wg.Go(func() { c.heartbeatLoop(loopsCtx) })
	c.wg.Go(func() { c.sweeperLoop(loopsCtx) })
	c.wg.Go(func() { c.reconcilerLoop(loopsCtx) })
	logger.Info().Msg("cluster support started")
	return nil
}

// Stop signals the goroutines to exit, waits for them, deletes this instance's heartbeat
// key (so peers detect us as gone within one sweep cycle), and closes the Valkey client.
// To be called when the connections have ended, since they deregister themselves.
func (c *ClusterSupport) Stop(ctx context.Context) {
	c.stopLoops()
	c.wg.Wait()

	// Best-effort: announce departure. If Valkey is already unreachable on shutdown, the
	// TTL will clear the key on its own.
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), valkeyTimeout)
	defer cancel()
	c.client.Do(delCtx, c.client.B().Del().Key(keyHeartbeat+c.myId).Build())

	c.client.Close()
}

// registerConnection records in Valkey that this instance has the connection. If that fails, reconcile makes up for it.
func (c *ClusterSupport) registerConnection(ctx context.Context, connId contract.ConnectionID) error {
	// Before Valkey, so that reconcile doesn't take the entry for a stale one
	c.myConnsMux.Lock()
	c.myConns[connId] = struct{}{}
	c.myConnsMux.Unlock()

	ctx, cancel := context.WithTimeout(ctx, valkeyTimeout)
	defer cancel()
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster").Str(contract.ConnectionIDKey, string(connId)).Logger()

	cmds := valkey.Commands{
		c.client.B().Multi().Build(),
		c.client.B().Set().Key(keyOwner + string(connId)).Value(c.myId).Build(),
		c.client.B().Sadd().Key(keyConnsByOwner + c.myId).Member(string(connId)).Build(),
		c.client.B().Exec().Build(),
	}
	resps := c.client.DoMulti(ctx, cmds...)
	for _, resp := range resps {
		if err := resp.Error(); err != nil {
			c.metrics.countRegistrationFailure(ctx, "register")
			logger.Error().Err(err).Msg("registerConnection failed")
			return fmt.Errorf("registerConnection: %w", err)
		}
	}
	return nil
}

// deregisterConnection removes the connection from Valkey. If that fails, reconcile makes up for it.
func (c *ClusterSupport) deregisterConnection(ctx context.Context, connId contract.ConnectionID) error {
	// Also if Valkey fails, so that reconcile takes the entry for a stale one, and removes it
	c.myConnsMux.Lock()
	delete(c.myConns, connId)
	c.myConnsMux.Unlock()

	// Also when the connection has ended because its context was canceled
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), valkeyTimeout)
	defer cancel()
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster").Str(contract.ConnectionIDKey, string(connId)).Logger()

	cmds := valkey.Commands{
		c.client.B().Multi().Build(),
		c.client.B().Del().Key(keyOwner + string(connId)).Build(),
		c.client.B().Srem().Key(keyConnsByOwner + c.myId).Member(string(connId)).Build(),
		c.client.B().Exec().Build(),
	}
	resps := c.client.DoMulti(ctx, cmds...)
	for _, resp := range resps {
		if err := resp.Error(); err != nil {
			c.metrics.countRegistrationFailure(ctx, "deregister")
			logger.Error().Err(err).Msg("deregisterConnection failed")
			return fmt.Errorf("deregisterConnection: %w", err)
		}
	}
	return nil
}

// peerAnswer is what the owner answered to a forwarded request.
type peerAnswer struct {
	status     int
	retryAfter string
}

// forwardPush forwards a push to the instance that owns the connection. See forward.
func (c *ClusterSupport) forwardPush(ctx context.Context, connId contract.ConnectionID, message string) (peerAnswer, error) {
	return c.forward(ctx, contract.MessagePath, connId, message)
}

// forwardDisconnect forwards the app's request to close a connection to the instance that owns it. See forward.
func (c *ClusterSupport) forwardDisconnect(ctx context.Context, connId contract.ConnectionID) (peerAnswer, error) {
	return c.forward(ctx, contract.DisconnectPath, connId, "")
}

// forward POSTs body to the same endpoint of the instance that owns the connection. The owner's answer is the app's to
// see, whatever it is: 429 and 503 are how the owner tells the app to slow down. The error is:
//   - errOwnerNotFound, if Valkey has no owner mapping: the connection doesn't exist;
//   - errForwardFailed, if the owner is registered, but can't be reached or doesn't answer. The Valkey entry is
//     intentionally NOT mutated, since this instance can't tell transient unreachability from death;
//   - another one, if the owner couldn't be looked up.
//
// If the owner is this instance, the caller should have found the connection locally: the entry is stale. It is cleaned
// up, and surfaces as errOwnerNotFound. So does the entry of a previous run at the address of this instance, but that is
// left to the sweeper, which also notifies the app. That also keeps requests from being forwarded in circles.
func (c *ClusterSupport) forward(ctx context.Context, path string, connId contract.ConnectionID, body string) (peerAnswer, error) {
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster").Str(contract.ConnectionIDKey, string(connId)).Logger()

	outcome := forwardRequestInvalid
	defer func() { c.metrics.countForward(ctx, path, outcome) }()
	// failedWith is for the failures that are also what the app's giving up looks like.
	failedWith := func(failure forwardOutcome) forwardOutcome {
		if ctx.Err() != nil {
			return forwardCanceled
		}
		return failure
	}

	ownerId, err := c.lookUpOwner(ctx, connId)
	if valkey.IsValkeyNil(err) {
		outcome = forwardConnectionGone
		return peerAnswer{}, errOwnerNotFound
	}
	if err != nil {
		outcome = failedWith(forwardOwnerLookupFailed)
		logger.Error().Err(err).Msg("owner lookup failed")
		return peerAnswer{}, fmt.Errorf("owner lookup: %w", err)
	}

	if ownerId == c.myId {
		outcome = forwardEntryStale
		logger.Warn().Msg("stale self-owned entry — cleaning up")
		_ = c.deregisterConnection(ctx, connId)
		return peerAnswer{}, errOwnerNotFound
	}

	ownerAddr := addrOfOwner(ownerId)
	if ownerAddr == addrOfOwner(c.myId) {
		outcome = forwardConnectionGone
		logger.Info().Str("ownerId", ownerId).Msg("the connection belonged to a previous run of this instance")
		return peerAnswer{}, errOwnerNotFound
	}

	peerCtx, cancel := context.WithTimeout(ctx, c.peerAnswerTimeout)
	defer cancel()
	connectTimer := time.AfterFunc(peerConnectTimeout, cancel)
	defer connectTimer.Stop()
	peerCtx = httptrace.WithClientTrace(peerCtx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connectTimer.Stop() },
	})

	peerUrl := fmt.Sprintf("%s://%s%s/%s", c.httpScheme, ownerAddr, path, connId)
	req, err := http.NewRequestWithContext(peerCtx, http.MethodPost, peerUrl, strings.NewReader(body))
	if err != nil {
		logger.Error().Err(err).Msg("failed to build the forwarded request")
		return peerAnswer{}, fmt.Errorf("forwarded request build: %w", err)
	}
	monitoring.InjectIntoHeader(peerCtx, req.Header)

	resp, err := c.peerClient.Do(req)
	if err != nil {
		outcome = failedWith(forwardOwnerUnreachable)
		logger.Error().Err(err).Str("ownerId", ownerId).Msg("forwarding HTTP call failed")
		return peerAnswer{}, errForwardFailed
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	outcome = forwardAnswered
	return peerAnswer{status: resp.StatusCode, retryAfter: resp.Header.Get("Retry-After")}, nil
}

func (c *ClusterSupport) lookUpOwner(ctx context.Context, connId contract.ConnectionID) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, valkeyTimeout)
	defer cancel()
	return c.client.Do(ctx, c.client.B().Get().Key(keyOwner+string(connId)).Build()).ToString()
}

func (c *ClusterSupport) heartbeatLoop(ctx context.Context) {
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.heartbeat").Logger()

	t := time.NewTicker(heartbeatInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.writeHeartbeat(ctx); err != nil {
				logger.Warn().Err(err).Msg("heartbeat write failed")
			}
		}
	}
}

func (c *ClusterSupport) writeHeartbeat(ctx context.Context) error {
	cmd := c.client.B().Set().
		Key(keyHeartbeat + c.myId).
		Value(strconv.FormatInt(time.Now().Unix(), 10)).
		ExSeconds(int64(heartbeatTTL.Seconds())).
		Build()
	return c.client.Do(ctx, cmd).Error()
}

func (c *ClusterSupport) sweeperLoop(ctx context.Context) {

	t := time.NewTicker(sweepInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.sweepOnce(ctx)
		}
	}
}

// sweepOnce runs a sweep, unless another instance is at it, and records how it went.
func (c *ClusterSupport) sweepOnce(ctx context.Context) {
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.sweeper").Logger()

	// At-most-one sweeper across the cluster. NX with TTL means a crashed sweeper
	// auto-releases the lock when the TTL expires.
	acquireCmd := c.client.B().Set().
		Key(keySweepLock).
		Value(c.myId).
		Nx().
		ExSeconds(int64(sweepLockTTL.Seconds())).
		Build()
	err := c.client.Do(ctx, acquireCmd).Error()
	if valkey.IsValkeyNil(err) {
		// NX failed: another instance holds the lock.
		return
	}
	if err != nil {
		logger.Warn().Err(err).Msg("sweep lock acquire failed")
		return
	}
	defer c.releaseSweepLock(ctx)

	start := time.Now()
	err = c.sweep(ctx)
	if ctx.Err() != nil {
		return // a sweep cut short by Stop says nothing about how long sweeps take
	}
	c.metrics.sweepFinished(ctx, start, err)
	if err != nil {
		logger.Warn().Err(err).Msg("sweep failed")
	}
}

// sweep reaps the connections of the dead owners. An owner that can't be reaped doesn't keep it from going on with the
// others: the error is about all of them.
func (c *ClusterSupport) sweep(ctx context.Context) error {
	var reapErrs []error
	var cursor uint64
	for {
		scanCmd := c.client.B().Scan().Cursor(cursor).Match(keyConnsByOwner + "*").Count(100).Build()
		entry, scanErr := c.client.Do(ctx, scanCmd).AsScanEntry()
		if scanErr != nil {
			return errors.Join(append(reapErrs, fmt.Errorf("scan: %w", scanErr))...)
		}
		for _, key := range entry.Elements {
			ownerId := key[len(keyConnsByOwner):]
			if ownerId == c.myId {
				continue
			}
			if err := c.reapIfDead(ctx, ownerId); err != nil {
				reapErrs = append(reapErrs, fmt.Errorf("reap %s: %w", ownerId, err))
			}
		}
		cursor = entry.Cursor
		if cursor == 0 {
			return errors.Join(reapErrs...)
		}
	}
}

// releaseSweepLock deletes the lock only if we still hold it (otherwise we'd risk
// freeing a successor sweeper's lock if our work overran the TTL). The check-and-del
// is done in a Lua script to keep it atomic.
func (c *ClusterSupport) releaseSweepLock(ctx context.Context) {
	const script = `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`
	cmd := c.client.B().Eval().Script(script).Numkeys(1).Key(keySweepLock).Arg(c.myId).Build()
	// Also when the sweep was cut short by Stop
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), valkeyTimeout)
	defer cancel()
	_ = c.client.Do(ctx, cmd).Error()
}

func (c *ClusterSupport) reapIfDead(ctx context.Context, ownerId string) error {
	exists, err := c.client.Do(ctx, c.client.B().Exists().Key(keyHeartbeat+ownerId).Build()).AsInt64()
	if err != nil {
		return fmt.Errorf("heartbeat exists: %w", err)
	}
	if exists == 1 {
		return nil
	}

	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.sweeper").Str("ownerId", ownerId).Logger()
	c.metrics.deadOwners.Add(ctx, 1)
	logger.Info().Msg("owner declared dead — reaping connections")

	connIds, err := c.client.Do(ctx, c.client.B().Smembers().Key(keyConnsByOwner+ownerId).Build()).AsStrSlice()
	if err != nil {
		return fmt.Errorf("smembers: %w", err)
	}

	for _, idStr := range connIds {
		if ctx.Err() != nil {
			return ctx.Err() // the rest is left to the next sweeper
		}
		c.notifyDisconnected(ctx, contract.ConnectionID(idStr))
		if ctx.Err() != nil {
			return ctx.Err() // the app may not have been notified: this one is left to the next sweeper, too
		}
		c.metrics.reapedConnections.Add(ctx, 1)
		if err := c.client.Do(ctx, c.client.B().Del().Key(keyOwner+idStr).Build()).Error(); err != nil {
			logger.Warn().Err(err).Str(contract.ConnectionIDKey, idStr).Msg("failed to delete owner key")
		}
	}
	if err := c.client.Do(ctx, c.client.B().Del().Key(keyConnsByOwner+ownerId).Build()).Error(); err != nil {
		logger.Warn().Err(err).Msg("failed to delete the owner's connections")
	}
	return nil
}

// notifyDisconnected fires POST /ws/disconnected/{connectionId} for a connection whose owner died. Best-effort: if the
// app refuses it or times out, we still proceed with the Valkey cleanup. The headers of the client's connect request,
// which the owner would send along, are lost with the owner.
func (c *ClusterSupport) notifyDisconnected(ctx context.Context, connId contract.ConnectionID) {
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.sweeper").Str(contract.ConnectionIDKey, string(connId)).Logger()

	status, err := c.app.Send(ctx, http.MethodPost, c.app.DisconnectedURL(connId), nil, http.Header{}, reapNotifyTimeout)
	if err != nil {
		if ctx.Err() == nil { // otherwise, it is this instance that gave up, and the next sweeper notifies the app
			c.metrics.countReapNotifyFailure(ctx, notifyErrorReason(err))
		}
		logger.Warn().Err(err).AnErr("cause", errors.Unwrap(err)).Msg("disconnect notify HTTP failed")
		return
	}
	if !appclient.IsSuccess(status) {
		c.metrics.countReapNotifyFailure(ctx, failureReason(status))
		logger.Warn().Int("status", status).Msg("the app refused the disconnect notification")
	}
}

func (c *ClusterSupport) reconcilerLoop(ctx context.Context) {
	t := time.NewTicker(reconcileInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.reconcileOnce(ctx)
		}
	}
}

// reconcileOnce runs a round of reconcile, and records how it went.
func (c *ClusterSupport) reconcileOnce(ctx context.Context) {
	start := time.Now()
	err := c.reconcile(ctx)
	if ctx.Err() != nil {
		return // a round cut short by Stop says nothing about how long rounds take
	}
	c.metrics.reconcileFinished(ctx, start, err)
	if err != nil {
		logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.reconciler").Logger()
		logger.Warn().Err(err).Msg("reconciling failed")
	}
}

// reconcile makes the registrations of this instance in Valkey match the connections that it has:
//   - It removes the entries that a failed deregistration left behind. The app isn't notified: it was, when the
//     connection ended.
//   - It registers the connections again whose entries are missing, because the registration failed, Valkey lost its
//     data, or a peer took this instance for dead.
func (c *ClusterSupport) reconcile(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, reconcileInterval)
	defer cancel()
	logger := zerolog.Ctx(ctx).With().Str("unit", "cluster.reconciler").Logger()

	// Valkey first, my connections second: what is registered in the meantime is then not taken for stale.
	persisted, err := c.persistedConns(ctx)
	if err != nil {
		return err
	}
	inMemory := c.snapshotMyConns()

	var stale []string
	for connId := range persisted {
		if _, ok := inMemory[contract.ConnectionID(connId)]; !ok {
			stale = append(stale, connId)
		}
	}
	if len(stale) > 0 {
		logger.Warn().Int("count", len(stale)).Msg("removing stale registrations")
		if err := c.removeEntries(ctx, stale); err != nil {
			return err
		}
	}

	var missing, toCheck []string
	for connId := range inMemory {
		if _, ok := persisted[string(connId)]; ok {
			toCheck = append(toCheck, string(connId))
		} else {
			missing = append(missing, string(connId))
		}
	}
	withoutOwner, err := c.withoutOwnerKey(ctx, toCheck)
	if err != nil {
		return err
	}
	missing = append(missing, withoutOwner...)
	if len(missing) == 0 {
		return nil
	}
	logger.Warn().Int("count", len(missing)).Msg("registering connections again")
	return c.registerAgain(ctx, missing)
}

// persistedConns returns the connections that Valkey has for this instance.
func (c *ClusterSupport) persistedConns(ctx context.Context) (map[string]struct{}, error) {
	connIds, err := c.client.Do(ctx, c.client.B().Smembers().Key(keyConnsByOwner+c.myId).Build()).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("smembers: %w", err)
	}
	persisted := make(map[string]struct{}, len(connIds))
	for _, connId := range connIds {
		persisted[connId] = struct{}{}
	}
	return persisted, nil
}

func (c *ClusterSupport) snapshotMyConns() map[contract.ConnectionID]struct{} {
	c.myConnsMux.Lock()
	defer c.myConnsMux.Unlock()
	return maps.Clone(c.myConns)
}

// withoutOwnerKey returns those of the connections that have no owner key.
func (c *ClusterSupport) withoutOwnerKey(ctx context.Context, connIds []string) ([]string, error) {
	var without []string
	for connIdBatch := range slices.Chunk(connIds, reconcileBatchSize) {
		owners, err := c.client.Do(ctx, c.client.B().Mget().Key(ownerKeys(connIdBatch)...).Build()).ToArray()
		if err != nil {
			return nil, fmt.Errorf("mget: %w", err)
		}
		for i := range owners {
			if owners[i].IsNil() {
				without = append(without, connIdBatch[i])
			}
		}
	}
	return without, nil
}

// registerAgain writes the entries of the connections. A connection that is deregistered in the meantime may get its
// entries back: the next round of reconcile removes them.
func (c *ClusterSupport) registerAgain(ctx context.Context, connIds []string) error {
	// If Valkey lost its data, the heartbeat is missing, too. Without it, a sweeper would reap the connections.
	if err := c.writeHeartbeat(ctx); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}

	for connIdBatch := range slices.Chunk(connIds, reconcileBatchSize) {
		persistOwners := c.client.B().Mset().KeyValue()
		persistMine := c.client.B().Sadd().Key(keyConnsByOwner + c.myId).Member(connIdBatch...).Build()
		for _, connId := range connIdBatch {
			persistOwners = persistOwners.KeyValue(keyOwner+connId, c.myId)
		}
		resps := c.client.DoMulti(ctx, persistOwners.Build(), persistMine)
		for _, resp := range resps {
			if err := resp.Error(); err != nil {
				return fmt.Errorf("register again: %w", err)
			}
		}
		c.metrics.countReconciled(ctx, "registered", len(connIdBatch))
	}
	return nil
}

// removeEntries deletes the entries of the connections, which are registered for this instance.
func (c *ClusterSupport) removeEntries(ctx context.Context, connIds []string) error {
	for connIdBatch := range slices.Chunk(connIds, reconcileBatchSize) {
		resps := c.client.DoMulti(ctx,
			c.client.B().Del().Key(ownerKeys(connIdBatch)...).Build(),
			c.client.B().Srem().Key(keyConnsByOwner+c.myId).Member(connIdBatch...).Build(),
		)
		for _, resp := range resps {
			if err := resp.Error(); err != nil {
				return fmt.Errorf("remove entries: %w", err)
			}
		}
		c.metrics.countReconciled(ctx, "removed", len(connIdBatch))
	}
	return nil
}

func ownerKeys(connIds []string) []string {
	keys := make([]string, len(connIds))
	for i, connId := range connIds {
		keys[i] = keyOwner + connId
	}
	return keys
}
