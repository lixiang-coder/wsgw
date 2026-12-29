package wsgw_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	wsgw "wsgw/internal"
	"wsgw/internal/config"
	"wsgw/internal/contract"
	"wsgw/pkgs/logging"
	"wsgw/test/metricstest"
	"wsgw/test/mockapp"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

// numClusterInstances is the cluster size used by the cluster integration suite.
// Three is the smallest size where the forwarding path is non-trivial: any one client
// has at least two non-owner peers to be reached via.
const numClusterInstances = 3

type clusterBaseTestSuite struct {
	suite.Suite
	instanceAddrs   []string
	wsGateways      []*wsgw.Server
	ctx             context.Context
	cancel          context.CancelFunc
	mockApp         mockapp.MockApp
	startValkey     func() valkeyServer
	valkey          valkeyServer
	settings        config.ClusterSettings
	metrics         metricstest.Metrics // of all instances together, since the suite started
	connIdGenerator func() contract.ConnectionID
	nextConnId      contract.ConnectionID
}

func NewClusterBaseTestSuite(ctx context.Context, startValkey func() valkeyServer, settings config.ClusterSettings) *clusterBaseTestSuite {
	return &clusterBaseTestSuite{ctx: ctx, startValkey: startValkey, settings: settings}
}

// lastPort is the last port that freePort has tried. It starts at random, so that test runs in parallel don't compete.
var lastPort atomic.Int32

func init() { lastPort.Store(20000 + rand.Int32N(10000)) }

// freePort returns a port that nobody listens on. It is only bound later, so it is taken from below the range that the
// system assigns ports from (32768 and above on Linux): otherwise, an outgoing connection could get it first.
func freePort() int {
	for range 1000 {
		port := int(lastPort.Add(1))
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			l.Close()
			return port
		}
	}
	panic("no free port found")
}

func (s *clusterBaseTestSuite) startMockApp() {
	s.mockApp = mockapp.NewMockApp(func() string {
		return fmt.Sprintf("http://%s", s.instanceAddrs[0])
	})
	if err := s.mockApp.Start(s.ctx); err != nil {
		panic(err)
	}
}

func (s *clusterBaseTestSuite) SetupSuite() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	s.cancel = stop

	logger := logging.Get().With().Logger()
	s.ctx = logger.WithContext(ctx)
	logger.Info().Msg("BEGIN cluster suite setup")

	s.valkey = s.startValkey()

	// Pre-allocate ports so each instance knows its own InstanceAddr before binding.
	ports := make([]int, numClusterInstances)
	for i := 0; i < numClusterInstances; i++ {
		ports[i] = freePort()
	}

	s.instanceAddrs = make([]string, numClusterInstances)
	for i, port := range ports {
		s.instanceAddrs[i] = fmt.Sprintf("127.0.0.1:%d", port)
	}

	s.startMockApp()

	s.metrics = metricstest.Collect(s.T())
	s.wsGateways = make([]*wsgw.Server, numClusterInstances)
	var wg sync.WaitGroup
	wg.Add(numClusterInstances)
	for i := 0; i < numClusterInstances; i++ {
		i := i
		configuration := defaultConfiguration(fmt.Sprintf("http://%s", s.mockApp.GetAppAddress()))
		configuration.ServerHost = "127.0.0.1"
		configuration.ServerPort = ports[i]
		configuration.InstanceAddr = s.instanceAddrs[i]
		configuration.Cluster = s.settings
		configuration.ValkeyURL = fmt.Sprintf("redis://%s", s.valkey.Addr())
		server := wsgw.NewServer(
			configuration,
			func(_ context.Context) contract.ConnectionID {
				if s.connIdGenerator == nil {
					return s.nextConnId
				}
				return s.connIdGenerator()
			},
		)
		s.wsGateways[i] = server

		go func() {
			err := server.SetupAndStart(
				s.ctx,
				configuration,
				func(_ context.Context, _ int, _ func(ctx context.Context) error) {
					logger.Info().Int("instance", i).Str("addr", s.instanceAddrs[i]).Msg("wsgw instance ready")
					wg.Done()
				},
			)
			logger.Warn().Err(err).Int("instance", i).Msg("wsgw instance exited")
		}()
	}
	wg.Wait()
}

func (s *clusterBaseTestSuite) TearDownSuite() {
	if s.mockApp != nil {
		s.mockApp.Stop(s.ctx)
	}
	// The gateways would wait 5 s for the connections that the client has opened, but never used.
	http.DefaultClient.CloseIdleConnections()
	for _, srv := range s.wsGateways {
		if srv != nil {
			srv.Stop(s.ctx)
		}
	}
	if s.valkey != nil {
		s.valkey.Close()
	}
	s.cancel()
}

// countNew returns a function that tells by how much the metric has grown since countNew was called, by the values of the
// tags. See metricstest.Metrics.ByTag.
func (s *clusterBaseTestSuite) countNew(name string, tags ...string) func() map[string]int64 {
	before := s.metrics.ByTag(s.T(), name, tags...)
	return func() map[string]int64 {
		grown := map[string]int64{}
		for tagValues, count := range s.metrics.ByTag(s.T(), name, tags...) {
			if count != before[tagValues] {
				grown[tagValues] = count - before[tagValues]
			}
		}
		return grown
	}
}

// instanceUrl returns the http base URL of the i-th wsgw instance.
func (s *clusterBaseTestSuite) instanceUrl(i int) string {
	return fmt.Sprintf("http://%s", s.instanceAddrs[i])
}

// pickPeer returns an instance index that is guaranteed to differ from `owner`.
// The returned index is deterministic given the inputs to keep test failures reproducible.
func (s *clusterBaseTestSuite) pickPeer(owner int, salt int) int {
	// Mod by (N-1) so the offset is in [1, N-1], then wrap around — this guarantees
	// the result is in [0, N) \ {owner}.
	return (owner + 1 + (salt % (numClusterInstances - 1))) % numClusterInstances
}

func (s *clusterBaseTestSuite) getCall(connId contract.ConnectionID, callIndex int) mock.Call {
	calls := s.mockApp.GetCalls(connId)
	return calls[callIndex]
}

func (s *clusterBaseTestSuite) assertArguments(call *mock.Call, objects ...interface{}) {
	call.Arguments.Assert(s.T(), objects...)
}

// postTo POSTs to the path of the instance at instanceUrl, as the app would, and returns the status of the answer.
func (s *clusterBaseTestSuite) postTo(ctx context.Context, instanceUrl string, path string, connId contract.ConnectionID) int {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s%s/%s", instanceUrl, path, connId), nil)
	s.Require().NoError(err)
	response, err := http.DefaultClient.Do(request)
	s.Require().NoError(err)
	response.Body.Close()
	return response.StatusCode
}
