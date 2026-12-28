package wsgw_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	wsgw "wsgw/internal"
	"wsgw/internal/contract"
	"wsgw/pkgs/logging"
	"wsgw/test/metricstest"
	"wsgw/test/mockapp"

	"github.com/alicebob/miniredis/v2"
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
	valkey          *miniredis.Miniredis
	metrics         metricstest.Metrics // of all instances together, since the suite started
	connIdGenerator func() contract.ConnectionID
	nextConnId      contract.ConnectionID
}

func NewClusterBaseTestSuite(ctx context.Context) *clusterBaseTestSuite {
	return &clusterBaseTestSuite{ctx: ctx}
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

	v, err := miniredis.Run()
	if err != nil {
		panic(fmt.Sprintf("miniredis start: %v", err))
	}
	s.valkey = v

	// Pre-allocate ports so each instance knows its own InstanceAddr before binding.
	// We open a listener on :0, read the port, then close it — wsgw rebinds in a
	// separate Listen call. The race window between close and rebind is tiny; if it
	// ever causes flakes we can refactor server.go to accept a pre-opened listener.
	ports := make([]int, numClusterInstances)
	for i := 0; i < numClusterInstances; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(fmt.Sprintf("port pre-allocate: %v", err))
		}
		_, portStr, _ := net.SplitHostPort(l.Addr().String())
		port, _ := strconv.Atoi(portStr)
		ports[i] = port
		l.Close()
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
