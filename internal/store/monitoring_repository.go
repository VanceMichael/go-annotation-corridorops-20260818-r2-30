package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"corridorops/internal/domain/monitoring"
	"corridorops/internal/fault"
)

type MonitoringRepository struct{ db *Database }

func NewMonitoringRepository(db *Database) *MonitoringRepository {
	return &MonitoringRepository{db: db}
}

func (repository *MonitoringRepository) RegisterSensor(ctx context.Context, sensor monitoring.Sensor) error {
	if err := sensor.Validate(); err != nil {
		return err
	}
	_, err := repository.db.db.ExecContext(ctx, `INSERT INTO corridor_sensors(id,tenant_id,corridor_id,segment_id,code,kind,unit,warning_threshold,critical_threshold,status,version,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		sensor.ID, sensor.TenantID, sensor.CorridorID, sensor.SegmentID, sensor.Code, sensor.Kind, sensor.Unit, sensor.WarningThreshold, sensor.CriticalThreshold, sensor.Status, sensor.Version, utc(sensor.CreatedAt), utc(sensor.UpdatedAt))
	if err != nil {
		return fault.Wrap(fault.CodeConflict, "monitoring.register_sensor", "sensor conflicts with persisted topology", err)
	}
	return nil
}

func (repository *MonitoringRepository) Sensor(ctx context.Context, tenantID, sensorID string) (monitoring.Sensor, error) {
	var sensor monitoring.Sensor
	var kind, status, created, updated string
	err := repository.db.db.QueryRowContext(ctx, `SELECT id,tenant_id,corridor_id,segment_id,code,kind,unit,warning_threshold,critical_threshold,status,version,created_at,updated_at FROM corridor_sensors WHERE tenant_id=? AND id=?`, tenantID, sensorID).Scan(
		&sensor.ID, &sensor.TenantID, &sensor.CorridorID, &sensor.SegmentID, &sensor.Code, &kind, &sensor.Unit, &sensor.WarningThreshold, &sensor.CriticalThreshold, &status, &sensor.Version, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return monitoring.Sensor{}, fault.New(fault.CodeNotFound, "monitoring.sensor", "sensor was not found")
	}
	if err != nil {
		return monitoring.Sensor{}, fault.Wrap(fault.CodeInternal, "monitoring.sensor", "query sensor", err)
	}
	sensor.Kind, sensor.Status = monitoring.SensorKind(kind), monitoring.SensorStatus(status)
	sensor.CreatedAt, err = parseTime(created)
	if err != nil {
		return monitoring.Sensor{}, err
	}
	sensor.UpdatedAt, err = parseTime(updated)
	if err != nil {
		return monitoring.Sensor{}, err
	}
	return sensor, nil
}

func (repository *MonitoringRepository) RecordReading(ctx context.Context, requestID string, reading monitoring.Reading, alarm *monitoring.Alarm) error {
	if err := reading.Validate(reading.ReceivedAt); err != nil {
		return err
	}
	if alarm != nil {
		if err := alarm.Validate(); err != nil {
			return err
		}
		if alarm.ReadingID != reading.ID || alarm.SensorID != reading.SensorID || alarm.TenantID != reading.TenantID {
			return fault.New(fault.CodeInvalid, "monitoring.record", "alarm does not belong to reading")
		}
	}
	return repository.db.WithTx(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `INSERT INTO sensor_readings(id,tenant_id,sensor_id,value,severity,observed_at,received_at) VALUES(?,?,?,?,?,?,?) ON CONFLICT(sensor_id,observed_at) DO NOTHING`,
			reading.ID, reading.TenantID, reading.SensorID, reading.Value, reading.Severity, utc(reading.ObservedAt), utc(reading.ReceivedAt))
		if err != nil {
			return fault.Wrap(fault.CodeInternal, "monitoring.record", "insert reading", err)
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return fault.New(fault.CodeConflict, "monitoring.record", "sensor reading already exists")
		}
		if alarm != nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO incident_alarms(id,tenant_id,reading_id,sensor_id,severity,status,attempts,available_at,last_error,version,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
				alarm.ID, alarm.TenantID, alarm.ReadingID, alarm.SensorID, alarm.Severity, alarm.Status, alarm.Attempts, utc(alarm.AvailableAt), alarm.LastError, alarm.Version, utc(alarm.CreatedAt), utc(alarm.UpdatedAt))
			if err != nil {
				return fault.Wrap(fault.CodeInternal, "monitoring.record", "insert alarm", err)
			}
		}
		outcome := "recorded"
		if alarm != nil {
			outcome = string(alarm.Severity)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO monitoring_audit(tenant_id,request_id,action,object_id,outcome,created_at) VALUES(?,?,?,?,?,?)`, reading.TenantID, requestID, "reading.record", reading.ID, outcome, utc(reading.ReceivedAt)); err != nil {
			return fault.Wrap(fault.CodeConflict, "monitoring.record", "persist monitoring audit", err)
		}
		return nil
	})
}

func (repository *MonitoringRepository) OpenAlarms(ctx context.Context, now time.Time, limit int) ([]monitoring.Alarm, error) {
	if limit < 1 || limit > 200 {
		return nil, fault.New(fault.CodeInvalid, "monitoring.open_alarms", "limit must be between 1 and 200")
	}
	rows, err := repository.db.db.QueryContext(ctx, `SELECT id,tenant_id,reading_id,sensor_id,severity,status,attempts,available_at,last_error,version,created_at,updated_at FROM incident_alarms WHERE status IN ('open','dispatching') AND available_at<=? ORDER BY CASE severity WHEN 'critical' THEN 0 ELSE 1 END,created_at,id LIMIT ?`, utc(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]monitoring.Alarm, 0, limit)
	for rows.Next() {
		var alarm monitoring.Alarm
		var severity, status, available, created, updated string
		if err := rows.Scan(&alarm.ID, &alarm.TenantID, &alarm.ReadingID, &alarm.SensorID, &severity, &status, &alarm.Attempts, &available, &alarm.LastError, &alarm.Version, &created, &updated); err != nil {
			return nil, err
		}
		alarm.Severity, alarm.Status = monitoring.Severity(severity), monitoring.AlarmStatus(status)
		alarm.AvailableAt, err = parseTime(available)
		if err != nil {
			return nil, err
		}
		alarm.CreatedAt, err = parseTime(created)
		if err != nil {
			return nil, err
		}
		alarm.UpdatedAt, err = parseTime(updated)
		if err != nil {
			return nil, err
		}
		result = append(result, alarm)
	}
	return result, rows.Err()
}

func (repository *MonitoringRepository) SaveAlarm(ctx context.Context, alarm monitoring.Alarm, expectedVersion int64) error {
	if err := alarm.Validate(); err != nil {
		return err
	}
	result, err := repository.db.db.ExecContext(ctx, `UPDATE incident_alarms SET status=?,attempts=?,available_at=?,last_error=?,version=?,updated_at=? WHERE tenant_id=? AND id=? AND version=?`, alarm.Status, alarm.Attempts, utc(alarm.AvailableAt), alarm.LastError, alarm.Version, utc(alarm.UpdatedAt), alarm.TenantID, alarm.ID, expectedVersion)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return fault.New(fault.CodeConflict, "monitoring.save_alarm", "alarm version changed")
	}
	return nil
}

func (repository *MonitoringRepository) Counts(ctx context.Context, tenantID string) (map[string]int, error) {
	result := map[string]int{}
	for key, query := range map[string]string{"sensors": "SELECT COUNT(*) FROM corridor_sensors WHERE tenant_id=?", "readings": "SELECT COUNT(*) FROM sensor_readings WHERE tenant_id=?", "alarms": "SELECT COUNT(*) FROM incident_alarms WHERE tenant_id=?", "audit": "SELECT COUNT(*) FROM monitoring_audit WHERE tenant_id=?"} {
		var count int
		if err := repository.db.db.QueryRowContext(ctx, query, tenantID).Scan(&count); err != nil {
			return nil, fmt.Errorf("count %s: %w", key, err)
		}
		result[key] = count
	}
	return result, nil
}
