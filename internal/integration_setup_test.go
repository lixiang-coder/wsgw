package wsgw_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	wsgw "wsgw/internal"
	"wsgw/internal/config"
	"wsgw/internal/contract"
)

// defaultConfiguration returns the configuration of a gateway with the default settings, listening on any free port.
func defaultConfiguration(appBaseUrl string) config.Config {
	return config.Config{
		ServerHost:           "localhost",
		ServerPort:           0,
		AppBaseUrl:           appBaseUrl,
		MaxIdleAppConns:      config.DefaultMaxIdleAppConns,
		MaxPushBytes:         config.DefaultMaxPushBytes,
		Push:                 config.DefaultPushSettings,
		Connect:              config.DefaultConnectSettings,
		Relay:                config.DefaultRelaySettings,
		Cluster:              config.DefaultClusterSettings,
		AckNewConnWithConnId: true,
	}
}

// startGateway runs a gateway until the test ends. It calls the app with httpClient, and assigns the connection ids
// conn-1, conn-2 and so on.
func startGateway(t *testing.T, configuration config.Config, httpClient *http.Client) *httptest.Server {
	var lastId atomic.Int64
	handler := wsgw.NewHandler(configuration, httpClient, func(context.Context) contract.ConnectionID {
		return contract.ConnectionID(fmt.Sprintf("conn-%d", lastId.Add(1)))
	})
	var running sync.WaitGroup
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		running.Add(1)
		defer running.Done()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(gateway.Close)
	// Closing the server doesn't wait for the handlers of WebSockets. What they wait for, such as the clients or a slow
	// app, is to end first: in cleanups registered after this one.
	t.Cleanup(running.Wait)
	return gateway
}

// receive returns the next value from the channel. It fails the test if there is none in time.
func receive[T any](t *testing.T, ch <-chan T) T {
	select {
	case value := <-ch:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("nothing received")
		panic("unreachable")
	}
}
