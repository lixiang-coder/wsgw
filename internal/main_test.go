package wsgw

import (
	"context"
	"io"
	"os"
	"testing"
	"wsgw/internal/config"
	"wsgw/pkgs/logging"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
)

// TestMain sets a meter provider before any test runs. Without one, OpenTelemetry would hand the metrics created so far,
// such as those of the integration tests' gateways, to the first provider that a test sets, and mix them with the
// test's own.
//
// With runGatewayEnvVar set, the test binary is a gateway instead. See runGatewayProcess.
func TestMain(m *testing.M) {
	if os.Getenv(runGatewayEnvVar) != "" {
		runGatewayProcess()
		return
	}
	otel.SetMeterProvider(noop.NewMeterProvider())
	m.Run()
}

// runGatewayEnvVar makes the test binary run a gateway, configured with the WSGW_ variables as usual.
const runGatewayEnvVar = "TEST_RUN_GATEWAY"

// runGatewayProcess runs a gateway in a process of its own, so that a test can kill it. It also ends when its standard
// input is closed, so that it doesn't outlive the tests, however they end.
func runGatewayProcess() {
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}()
	conf := config.GetConfig(nil)
	logger := logging.Get().With().Str("instance", conf.InstanceAddr).Logger()
	err := NewServer(conf, CreateID).SetupAndStart(logger.WithContext(context.Background()), conf, nil)
	logger.Fatal().Err(err).Msg("the gateway ended by itself")
}
