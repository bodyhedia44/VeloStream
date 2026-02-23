package models

import "time"






type Video struct {
	ID          string    `gorm:"primaryKey" json:"id"`
	UserID      string    `json:"user_id"`
	Title       string    `json:"title"`
	Status      string    `json:"status"`
	Duration    int       `json:"duration"`
	Resolutions []string  `gorm:"type:jsonb" json:"resolutions"`
	CreatedAt   time.Time `json:"created_at"`
}

type VideoFile struct {
	ID         string `gorm:"primaryKey" json:"id"`
	VideoID    string `json:"video_id"`
	Resolution string `json:"resolution"`
	Format     string `json:"format"`
	ObjectPath string `json:"object_path"`
}

type TranscodeJob struct {
	VideoID    string `json:"video_id"`
	ObjectPath string `json:"object_path"`
	Resolution string `json:"resolution"`
	Priority   int    `json:"priority"`   // NEW: Priority level
	RetryCount int    `json:"retry_count"` // NEW: Current retry attempt
	MaxRetries int    `json:"max_retries"` // NEW: Maximum retries allowed
}
