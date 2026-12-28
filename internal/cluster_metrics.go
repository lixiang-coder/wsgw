package wsgw

import (
	"context"
	"errors"
	"time"
	"wsgw/internal/appclient"
	"wsgw/internal/config"
	"wsgw/pkgs/monitoring"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// forwardOutcome is how forwarding a request of the app ended.
type forwardOutcome string

const (
	forwardAnswered          forwardOutcome = "answered"      // the owner answered, whatever its answer was
	forwardConnectionGone    forwardOutcome = "gone"          // no instance has the connection
	forwardEntryStale        forwardOutcome = "stale"         // as forwardConnectionGone, but this instance was still registered as the owner: cleaned up
	forwardOwnerLookupFailed forwardOutcome = "lookup_failed" // Valkey didn't tell who the owner is
	forwardOwnerUnreachable  forwardOutcome = "unreachable"   // the owner couldn't be reached, or didn't answer in time
	forwardCanceled          forwardOutcome = "canceled"      // the app stopped waiting
	forwardRequestInvalid    forwardOutcome = "error"         // the request to the owner couldn't be created
)

// A sweep takes a few milliseconds if every owner is alive, and up to reapNotifyTimeout for each connection of a dead one.
var sweepDurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}

type clusterMetrics struct {
	sweepDuration        metric.Float64Histogram
	deadOwners           metric.Int64Counter
	reapedConnections    metric.Int64Counter
	reapNotifyFailures   metric.Int64Counter
	forwards             metric.Int64Counter
	registrationFailures metric.Int64Counter
	reconcileDuration    metric.Float64Histogram
	reconciled           metric.Int64Counter
}

func newClusterMetrics() clusterMetrics {
	sweepDuration, err := otel.Meter(config.OtelScope).Float64Histogram("wsgw.cluster.sweep.duration",
		metric.WithDescription("How long the sweeps of this instance take, by outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(sweepDurationBuckets...))
	if err != nil {
		panic(err)
	}
	reconcileDuration, err := otel.Meter(config.OtelScope).Float64Histogram("wsgw.cluster.reconcile.duration",
		metric.WithDescription("How long it takes to compare this instance's registrations in Valkey with its connections, and to correct them, by outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(pushDurationBuckets...)) // up to 10 s, as the default ReconcileInterval
	if err != nil {
		panic(err)
	}
	return clusterMetrics{
		sweepDuration:        sweepDuration,
		deadOwners:           monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.dead_owners", "Dead instances found by the sweeper; again in the next sweep, if they couldn't be cleaned up"),
		reapedConnections:    monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.reaped_connections", "Connections of dead instances that the sweeper cleaned up"),
		reapNotifyFailures:   monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.reap.notification_failures", "Reaped connections whose end the app couldn't be notified of, by reason"),
		forwards:             monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.forwards", "Requests of the app for connections that this instance doesn't have, by path and outcome"),
		registrationFailures: monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.registration_failures", "Failures to register or deregister a connection in Valkey, by operation"),
		reconcileDuration:    reconcileDuration,
		reconciled:           monitoring.CreateCounter(config.OtelScope, "wsgw.cluster.reconciled_connections", "Connections whose registration in Valkey was wrong, and has been corrected, by correction"),
	}
}

func (m *clusterMetrics) sweepFinished(ctx context.Context, start time.Time, err error) {
	m.sweepDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("outcome", outcomeOf(err))))
}

// outcomeOf tells how a sweep or a round of reconcile ended.
func outcomeOf(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

// countForward counts a forwarded request. The path is the endpoint's, without the connection id: otherwise, each
// connection would get its own time series.
func (m *clusterMetrics) countForward(ctx context.Context, path string, outcome forwardOutcome) {
	m.forwards.Add(ctx, 1, metric.WithAttributes(attribute.String("path", path), attribute.String("outcome", string(outcome))))
}

func (m *clusterMetrics) countRegistrationFailure(ctx context.Context, operation string) {
	m.registrationFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation)))
}

func (m *clusterMetrics) reconcileFinished(ctx context.Context, start time.Time, err error) {
	m.reconcileDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("outcome", outcomeOf(err))))
}

// countReconciled counts corrected registrations. The correction is "registered" if the entries were missing, and
// "removed" if they were stale.
func (m *clusterMetrics) countReconciled(ctx context.Context, correction string, connections int) {
	m.reconciled.Add(ctx, int64(connections), metric.WithAttributes(attribute.String("correction", correction)))
}

func (m *clusterMetrics) countReapNotifyFailure(ctx context.Context, reason string) {
	m.reapNotifyFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// notifyErrorReason tells why the app didn't answer a notification.
func notifyErrorReason(err error) string {
	var timeout appclient.TimeoutError
	switch {
	case errors.As(err, &timeout):
		return "timeout"
	case errors.Is(err, appclient.ErrUnreachable):
		return "unreachable"
	default:
		return "other"
	}
}
