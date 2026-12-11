// Package telemetry configures OpenTelemetry tracing and metrics providers.
package telemetry

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"google.golang.org/grpc/credentials"
)

const shutdownTimeout = 5 * time.Second

// Option customizes OTLP exporter configuration.
type Option func(*options)

type options struct {
	insecure  bool
	tlsConfig *tls.Config
}

// WithTLS enables TLS using system roots (or the default gRPC transport credentials).
func WithTLS() Option {
	return func(o *options) {
		o.insecure = false
		o.tlsConfig = nil
	}
}

// WithTLSConfig enables TLS with an explicit *tls.Config.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *options) {
		o.insecure = false
		o.tlsConfig = cfg
	}
}

// WithInsecure disables TLS on OTLP gRPC exporters (for local dev or sidecar collectors).
func WithInsecure() Option {
	return func(o *options) {
		o.insecure = true
		o.tlsConfig = nil
	}
}

// New installs global TracerProvider and MeterProvider for serviceName.
// When otlpEndpoint is empty, no-op providers are used (local/dev friendly).
// TLS is enabled by default; pass WithInsecure() for plaintext local collectors.
// Cleanup flushes pending telemetry with a bounded timeout.
func New(ctx context.Context, serviceName, version, otlpEndpoint string, opts ...Option) (func(), error) {
	if otlpEndpoint == "" {
		return func() {}, nil
	}

	var cfg options
	for _, opt := range opts {
		opt(&cfg)
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceVersion(version),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: resource: %w", err)
	}

	traceOpts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(otlpEndpoint)}
	metricOpts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpoint(otlpEndpoint)}
	if cfg.insecure {
		traceOpts = append(traceOpts, otlptracegrpc.WithInsecure())
		metricOpts = append(metricOpts, otlpmetricgrpc.WithInsecure())
	} else if cfg.tlsConfig != nil {
		creds := credentials.NewTLS(cfg.tlsConfig)
		traceOpts = append(traceOpts, otlptracegrpc.WithTLSCredentials(creds))
		metricOpts = append(metricOpts, otlpmetricgrpc.WithTLSCredentials(creds))
	}

	traceExp, err := otlptracegrpc.New(ctx, traceOpts...)
	if err != nil {
		return nil, fmt.Errorf("telemetry: trace exporter: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	metricExp, err := otlpmetricgrpc.New(ctx, metricOpts...)
	if err != nil {
		_ = tp.Shutdown(ctx)
		return nil, fmt.Errorf("telemetry: metric exporter: %w", err)
	}

	mp := metric.NewMeterProvider(
		metric.WithReader(metric.NewPeriodicReader(metricExp)),
		metric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	cleanup := func() {
		cctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		_ = mp.Shutdown(cctx)
		_ = tp.Shutdown(cctx)
	}
	return cleanup, nil
}
