package database

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/config"
	applogger "github.com/tldr-it-stepankutaj/openvpn-mng/internal/logger"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

var DB *gorm.DB

// Initialize initializes the database connection
func Initialize(dbCfg *config.DatabaseConfig, logCfg *config.LoggingConfig) error {
	var dialector gorm.Dialector

	switch dbCfg.Type {
	case "postgres":
		dialector = postgres.Open(dbCfg.GetDSN())
	case "mysql":
		dialector = mysql.Open(dbCfg.GetDSN())
	default:
		return fmt.Errorf("unsupported database type: %s", dbCfg.Type)
	}

	// Use custom GORM logger that integrates with our logging system
	gormLogger := applogger.NewGormLogger(logCfg)

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger:                                   gormLogger,
		DisableForeignKeyConstraintWhenMigrating: true,
	})
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}

	DB = db
	return nil
}

// Migrate runs database migrations
func Migrate() error {
	applogger.Info("Database migrations started")

	// Define tables to migrate (order matters for foreign keys)
	tables := []struct {
		name  string
		model interface{}
	}{
		{"users", &models.User{}},
		{"groups", &models.Group{}},
		{"user_groups", &models.UserGroup{}},
		{"networks", &models.Network{}},
		{"network_groups", &models.NetworkGroup{}},
		{"audit_logs", &models.AuditLog{}},
		{"vpn_sessions", &models.VpnSession{}},
		{"vpn_traffic_stats", &models.VpnTrafficStats{}},
		{"vpn_client_configs", &models.VpnClientConfig{}},
	}

	for _, t := range tables {
		applogger.Debug("Migrating table", "table", t.name)
		if err := DB.AutoMigrate(t.model); err != nil {
			return fmt.Errorf("failed to migrate %s: %w", t.name, err)
		}
	}

	// Backfill active_user_id for sessions that were active before this column
	// existed, so the unique index also protects legacy sessions. The backfill
	// is done in Go rather than with a self-referencing UPDATE because MySQL
	// rejects subqueries against the table being updated. Users that already
	// have more than one active session (created before the invariant was
	// introduced) are deliberately left untouched; their queries still
	// collapse to the most recent session.
	if err := backfillActiveSessionMarkers(); err != nil {
		applogger.Warn("Could not backfill active session markers", "error", err)
	}

	applogger.Info("Database migrations completed")
	return nil
}

// backfillActiveSessionMarkers fills active_user_id for active sessions that
// predate the column. Each user is handled individually so duplicate legacy
// active sessions can be skipped safely and the unique index is never violated.
func backfillActiveSessionMarkers() error {
	type activeCount struct {
		UserID uuid.UUID
		Count  int64
	}
	var counts []activeCount
	if err := DB.Model(&models.VpnSession{}).
		Select("user_id, COUNT(*) AS count").
		Where("disconnected_at IS NULL").
		Group("user_id").
		Scan(&counts).Error; err != nil {
		return err
	}

	for _, c := range counts {
		if c.Count != 1 {
			continue
		}
		// Only one session can be active for this user, so the conditional
		// update can never collide with another row.
		if err := DB.Model(&models.VpnSession{}).
			Where("user_id = ? AND disconnected_at IS NULL AND active_user_id IS NULL", c.UserID).
			Update("active_user_id", gorm.Expr("user_id")).Error; err != nil {
			return err
		}
	}
	return nil
}

// GetDB returns the database instance
func GetDB() *gorm.DB {
	return DB
}

// SetDB sets the database instance (used for testing)
func SetDB(db *gorm.DB) {
	DB = db
}

// Close closes the database connection
func Close() error {
	sqlDB, err := DB.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
