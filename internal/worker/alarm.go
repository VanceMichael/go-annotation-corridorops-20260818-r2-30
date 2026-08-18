package worker

import (
	"context"
	"errors"
	"sync"
	"time"

	"corridorops/internal/domain/monitoring"
	"corridorops/internal/store"
)

type AlarmNotifier interface {
	Notify(context.Context, monitoring.Alarm) error
}

type LogAlarmNotifier struct{}

func (LogAlarmNotifier) Notify(ctx context.Context, alarm monitoring.Alarm) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return nil
}

type AlarmWorker struct {
	repository *store.MonitoringRepository
	notifier   AlarmNotifier
	interval   time.Duration
	batch      int
	wait       sync.WaitGroup
}

func NewAlarmWorker(db *store.Database, notifier AlarmNotifier, interval time.Duration, batch int) *AlarmWorker {
	return &AlarmWorker{repository: store.NewMonitoringRepository(db), notifier: notifier, interval: interval, batch: batch}
}

func (worker *AlarmWorker) Run(ctx context.Context) {
	worker.wait.Add(1)
	defer worker.wait.Done()
	ticker := time.NewTicker(worker.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = worker.Process(ctx, time.Now().UTC())
		}
	}
}

func (worker *AlarmWorker) Wait() { worker.wait.Wait() }

func (worker *AlarmWorker) Process(ctx context.Context, now time.Time) error {
	alarms, err := worker.repository.OpenAlarms(ctx, now, worker.batch)
	if err != nil {
		return err
	}
	for _, alarm := range alarms {
		if err := worker.processOne(ctx, now, alarm); err != nil && errors.Is(err, context.Canceled) {
			return err
		}
	}
	return nil
}

func (worker *AlarmWorker) processOne(ctx context.Context, now time.Time, alarm monitoring.Alarm) error {
	previous := alarm.Version
	alarm.Status = monitoring.AlarmDispatching
	alarm.Version++
	alarm.UpdatedAt = now
	notifyErr := worker.notifier.Notify(ctx, alarm)
	if notifyErr == nil {
		alarm.Status = monitoring.AlarmAcknowledged
		alarm.LastError = ""
	} else {
		alarm.Attempts++
		alarm.LastError = notifyErr.Error()
		if alarm.Attempts >= 5 {
			alarm.Status = monitoring.AlarmPermanentFailure
		} else {
			alarm.Status = monitoring.AlarmOpen
			alarm.AvailableAt = now.Add(time.Duration(1<<min(alarm.Attempts, 8)) * time.Second)
		}
	}
	return worker.repository.SaveAlarm(ctx, alarm, previous)
}
