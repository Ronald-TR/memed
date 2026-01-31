package telemetry

import (
	"context"
	"log"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
)

func InitOpenTelemetry(serviceName, serviceVersion string) (func(), error) {
	ctx := context.Background()

	// Get environment variables
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:4317"
	}

	// Create resource
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceVersion(serviceVersion),
			semconv.DeploymentEnvironment(os.Getenv("OTEL_DEPLOYMENT_ENVIRONMENT")),
		),
	)
	if err != nil {
		return nil, err
	}

	// Initialize metrics if enabled
	if os.Getenv("OTEL_METRICS_EXPORTER") == "otlp" {
		if err := initMetrics(ctx, endpoint, res); err != nil {
			log.Printf("Failed to initialize metrics: %v", err)
		}
	}

	// Initialize traces if enabled
	var traceShutdown func()
	if os.Getenv("OTEL_TRACES_EXPORTER") == "otlp" {
		traceShutdown, err = initTraces(ctx, endpoint, res)
		if err != nil {
			log.Printf("Failed to initialize traces: %v", err)
		}
	}

	return func() {
		if traceShutdown != nil {
			traceShutdown()
		}
	}, nil
}

func initMetrics(ctx context.Context, endpoint string, res *resource.Resource) error {
	metricExporter, err := otlpmetricgrpc.New(ctx,
		otlpmetricgrpc.WithEndpoint(endpoint),
		otlpmetricgrpc.WithInsecure(),
	)
	if err != nil {
		return err
	}

	metricReader := sdkmetric.NewPeriodicReader(metricExporter)
	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(metricReader),
	)

	otel.SetMeterProvider(meterProvider)
	return nil
}

func initTraces(ctx context.Context, endpoint string, res *resource.Resource) (func(), error) {
	traceExporter, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}

	traceProvider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(traceProvider)
	otel.SetTextMapPropagator(getPropagator())

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5)
		defer cancel()
		traceProvider.Shutdown(ctx)
	}, nil
}

func getPropagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
}
