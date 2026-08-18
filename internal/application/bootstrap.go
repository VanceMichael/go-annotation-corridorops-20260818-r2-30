package application

import (
	"context"
	"corridorops/internal/domain/corridor"
	"corridorops/internal/domain/segment"
	"corridorops/internal/domain/vehicle"
	"corridorops/internal/platform/identity"
	"corridorops/internal/platform/page"
	"corridorops/internal/store"
	"time"
)

func Bootstrap(ctx context.Context, db *store.Database, ids identity.Generator, tenant string, now time.Time) error {
	corridors := store.NewCorridorRepository(db)
	list, err := corridors.List(ctx, tenant, "", pageRequest())
	if err != nil {
		return err
	}
	if list.Total > 0 {
		return nil
	}
	corridorID := ids.New("corridor")
	f := corridor.Corridor{ID: corridorID, TenantID: tenant, Name: "East River Utility Corridor", Timezone: "Asia/Shanghai", District: "east-river", LengthMeters: 420, Status: corridor.StatusActive, Version: 1, CreatedAt: now, UpdatedAt: now}
	if err := corridors.Create(ctx, f); err != nil {
		return err
	}
	segments := store.NewSegmentRepository(db)
	for i, code := range []string{"ES-A01", "ES-A02", "ES-B01", "ES-B02"} {
		value := segment.Segment{ID: ids.New("segment"), TenantID: tenant, CorridorID: corridorID, Code: code, RiskScore: 8000 + i*500, LastServiceAt: now.AddDate(0, -2, 0), Status: segment.StatusAvailable, Version: 1, CreatedAt: now, UpdatedAt: now}
		if err := segments.Create(ctx, value); err != nil {
			return err
		}
	}
	vehicles := store.NewVehicleRepository(db)
	for _, item := range []struct {
		name         string
		seats, cargo int
	}{{"Inspection Van 7", 18, 12000}, {"Emergency Carrier 3", 12, 8000}} {
		value := vehicle.Vehicle{ID: ids.New("vehicle"), TenantID: tenant, Name: item.name, Depot: "East Depot", PersonnelCapacity: item.seats, EquipmentCapacityKG: item.cargo, InspectionDue: now.AddDate(1, 0, 0), Status: vehicle.StatusAvailable, Version: 1, CreatedAt: now, UpdatedAt: now}
		if err := vehicles.Create(ctx, value); err != nil {
			return err
		}
	}
	return nil
}

func pageRequest() page.Request { return page.Request{Limit: 1, Sort: "id"} }
