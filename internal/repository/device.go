package repository

import (
	"context"
	"database/sql"
	"errors"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// DeviceRepository handles device data
type DeviceRepository struct {
	db *sqlx.DB
}

// NewDeviceRepository creates a new device repository
func NewDeviceRepository(db *sqlx.DB) *DeviceRepository {
	return &DeviceRepository{db: db}
}

// RegisterDevice registers or updates a device
func (r *DeviceRepository) RegisterDevice(ctx context.Context, device *models.Device) error {
	query := `
		INSERT INTO user_devices (user_id, fcm_token, device_type, device_name, app_version, is_active, disabled_reason, disabled_at)
		VALUES ($1, $2, $3, $4, $5, TRUE, NULL, NULL)
		ON CONFLICT (fcm_token) DO UPDATE SET
			user_id = EXCLUDED.user_id,
			device_type = EXCLUDED.device_type,
			device_name = EXCLUDED.device_name,
			app_version = EXCLUDED.app_version,
			is_active = TRUE,
			disabled_reason = NULL,
			disabled_at = NULL,
			last_active_at = NOW()
		RETURNING id, last_active_at, created_at
	`

	var deviceName sql.NullString
	if device.DeviceName.Valid {
		deviceName.String = device.DeviceName.String
		deviceName.Valid = true
	}

	var appVersion sql.NullString
	if device.AppVersion.Valid {
		appVersion.String = device.AppVersion.String
		appVersion.Valid = true
	}

	err := r.db.QueryRowContext(ctx, query,
		device.UserID, device.FCMToken, device.DeviceType, deviceName, appVersion,
	).Scan(&device.ID, &device.LastActiveAt, &device.CreatedAt)

	return err
}

// UnregisterDevice removes a device
func (r *DeviceRepository) UnregisterDevice(ctx context.Context, deviceID uuid.UUID, userID uuid.UUID) error {
	query := `DELETE FROM user_devices WHERE id = $1 AND user_id = $2`
	result, err := r.db.ExecContext(ctx, query, deviceID, userID)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return errors.New("device not found")
	}

	return nil
}

// GetUserDevices returns all devices for a user
func (r *DeviceRepository) GetUserDevices(ctx context.Context, userID uuid.UUID) ([]models.Device, error) {
	query := `
		SELECT id, user_id, fcm_token, device_type, device_name, app_version,
		       is_active, disabled_reason, disabled_at, last_active_at, created_at
		FROM user_devices
		WHERE user_id = $1
		  AND is_active = TRUE
		ORDER BY last_active_at DESC
	`
	var devices []models.Device
	err := r.db.SelectContext(ctx, &devices, query, userID)
	return devices, err
}

// GetDeviceByToken returns a device by FCM token
func (r *DeviceRepository) GetDeviceByToken(ctx context.Context, token string) (*models.Device, error) {
	var device models.Device
	query := `
		SELECT id, user_id, fcm_token, device_type, device_name, app_version,
		       is_active, disabled_reason, disabled_at, last_active_at, created_at
		FROM user_devices
		WHERE fcm_token = $1
	`
	err := r.db.GetContext(ctx, &device, query, token)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &device, nil
}

// UpdateLastActive updates the last active timestamp
func (r *DeviceRepository) UpdateLastActive(ctx context.Context, deviceID uuid.UUID) error {
	query := `UPDATE user_devices SET last_active_at = NOW() WHERE id = $1`
	_, err := r.db.ExecContext(ctx, query, deviceID)
	return err
}

func (r *DeviceRepository) DisableDeviceToken(ctx context.Context, token string, reason string) error {
	query := `
		UPDATE user_devices
		SET is_active = FALSE,
		    disabled_reason = $2,
		    disabled_at = NOW()
		WHERE fcm_token = $1
		  AND is_active = TRUE
	`
	_, err := r.db.ExecContext(ctx, query, token, reason)
	return err
}
