package application

import (
	"context"
	"strings"
	"time"

	"corridorops/internal/domain/monitoring"
	"corridorops/internal/fault"
	"corridorops/internal/store"
)

type TelemetryInput struct {
	TenantID   string    `json:"tenant_id"`
	SensorID   string    `json:"sensor_id"`
	RequestID  string    `json:"request_id"`
	Value      float64   `json:"value"`
	ObservedAt time.Time `json:"observed_at"`
}

type TelemetryResult struct {
	Reading monitoring.Reading `json:"reading"`
	Alarm   *monitoring.Alarm  `json:"alarm,omitempty"`
}

func (coordinator *Coordinator) RecordTelemetry(ctx context.Context, input TelemetryInput) (TelemetryResult, error) {
	if strings.TrimSpace(input.TenantID) == "" || strings.TrimSpace(input.SensorID) == "" || strings.TrimSpace(input.RequestID) == "" {
		return TelemetryResult{}, fault.New(fault.CodeInvalid, "monitoring.record", "tenant, sensor and request ID are required")
	}
	select {
	case <-ctx.Done():
		return TelemetryResult{}, fault.Wrap(fault.CodeCanceled, "monitoring.record", "request canceled", ctx.Err())
	default:
	}
	repository := store.NewMonitoringRepository(coordinator.DB)
	sensor, err := repository.Sensor(ctx, input.TenantID, input.SensorID)
	if err != nil {
		return TelemetryResult{}, err
	}
	if sensor.Status != monitoring.SensorActive {
		return TelemetryResult{}, fault.New(fault.CodePrecondition, "monitoring.record", "sensor is not active")
	}
	now := coordinator.Clock.Now().UTC()
	if input.ObservedAt.IsZero() {
		input.ObservedAt = now
	}
	severity := sensor.Classify(input.Value)
	reading := monitoring.Reading{ID: coordinator.IDs.New("reading"), TenantID: input.TenantID, SensorID: input.SensorID, Value: input.Value, Severity: severity, ObservedAt: input.ObservedAt.UTC(), ReceivedAt: now}
	var alarm *monitoring.Alarm
	if severity != monitoring.SeverityNormal {
		alarm = &monitoring.Alarm{ID: coordinator.IDs.New("alarm"), TenantID: input.TenantID, ReadingID: reading.ID, SensorID: input.SensorID, Severity: severity, Status: monitoring.AlarmOpen, Attempts: 0, AvailableAt: now, Version: 1, CreatedAt: now, UpdatedAt: now}
	}
	if err := repository.RecordReading(ctx, input.RequestID, reading, alarm); err != nil {
		return TelemetryResult{}, err
	}
	return TelemetryResult{Reading: reading, Alarm: alarm}, nil
}

func (coordinator *Coordinator) MonitoringOverview(ctx context.Context, tenantID string) (map[string]int, error) {
	return store.NewMonitoringRepository(coordinator.DB).Counts(ctx, tenantID)
}
