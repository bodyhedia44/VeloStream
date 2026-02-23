package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/streadway/amqp"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"video-pipeline/pkg/models"
)

type Worker struct {
	minio    *minio.Client
	db       *gorm.DB
	rabbitmq *amqp.Channel
	queueName string
}

func NewWorker(minioClient *minio.Client, db *gorm.DB, rabbitCh *amqp.Channel, queueName string) *Worker {
	return &Worker{
		minio:    minioClient,
		db:       db,
		rabbitmq: rabbitCh,
		queueName: queueName,
	}
}

func (w *Worker) ProcessJob(job models.TranscodeJob) error {
	log.Printf("🎬 Processing [%s]: %s -> %s (priority: %d, retry: %d/%d)", 
		w.queueName, job.VideoID, job.Resolution, job.Priority, job.RetryCount, job.MaxRetries)

	jobTempDir := filepath.Join("/tmp", fmt.Sprintf("%s-%s-%d", job.VideoID, job.Resolution, time.Now().Unix()))
	os.MkdirAll(jobTempDir, 0755)
	defer os.RemoveAll(jobTempDir)

	tmpInput := filepath.Join(jobTempDir, "input.mp4")
	
	log.Printf("⬇️  Downloading video from MinIO...")
	err := w.minio.FGetObject(context.Background(), "videos", job.ObjectPath, tmpInput, minio.GetObjectOptions{})
	if err != nil {
		return fmt.Errorf("download failed: %v", err)
	}
	log.Printf("✅ Download complete")

	outputDir := filepath.Join(jobTempDir, job.Resolution)
	os.MkdirAll(outputDir, 0755)
	outputPlaylist := filepath.Join(outputDir, "index.m3u8")

	log.Printf("🎥 Transcoding to %s...", job.Resolution)
	scale := getScale(job.Resolution)
	
	cmd := exec.Command("ffmpeg",
		"-i", tmpInput,
		"-vf", fmt.Sprintf("scale=%s", scale),
		"-c:v", "libx264",
		"-preset", "medium",
		"-crf", "23",
		"-c:a", "aac",
		"-b:a", "128k",
		"-hls_time", "6",
		"-hls_playlist_type", "vod",
		"-hls_segment_filename", filepath.Join(outputDir, "segment_%03d.ts"),
		"-y",
		outputPlaylist,
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		log.Printf("FFmpeg output: %s", string(output))
		return fmt.Errorf("ffmpeg failed: %v", err)
	}
	log.Printf("✅ Transcoding complete")

	log.Printf("⬆️  Uploading processed files to MinIO...")
	files, _ := filepath.Glob(filepath.Join(outputDir, "*"))
	
	for _, file := range files {
		objectPath := fmt.Sprintf("processed-videos/%s/%s/%s", job.VideoID, job.Resolution, filepath.Base(file))
		
		contentType := "application/octet-stream"
		if filepath.Ext(file) == ".m3u8" {
			contentType = "application/vnd.apple.mpegurl"
		} else if filepath.Ext(file) == ".ts" {
			contentType = "video/mp2t"
		}
		
		_, err = w.minio.FPutObject(context.Background(), "videos", objectPath, file, minio.PutObjectOptions{
			ContentType: contentType,
		})
		if err != nil {
			return fmt.Errorf("upload failed: %v", err)
		}
	}
	log.Printf("✅ Upload complete (%d files)", len(files))

	videoFile := models.VideoFile{
		ID:         uuid.New().String(),
		VideoID:    job.VideoID,
		Resolution: job.Resolution,
		Format:     "hls",
		ObjectPath: fmt.Sprintf("processed-videos/%s/%s/index.m3u8", job.VideoID, job.Resolution),
	}
	w.db.Create(&videoFile)
	log.Printf("💾 Saved to database")

	var count int64
	w.db.Model(&models.VideoFile{}).Where("video_id = ?", job.VideoID).Count(&count)
	
	if count == 4 { // 720p, 480p, 1080p, 144p
		log.Printf("🎉 All resolutions complete for %s!", job.VideoID)
		w.db.Model(&models.Video{}).Where("id = ?", job.VideoID).Update("status", "ready")
		w.minio.RemoveObject(context.Background(), "videos", job.ObjectPath, minio.RemoveObjectOptions{})
		log.Printf("🗑️  Raw video deleted")
	}

	log.Printf("✨ Completed: %s -> %s", job.VideoID, job.Resolution)
	return nil
}

func (w *Worker) handleRetry(job models.TranscodeJob) {
	if job.RetryCount < job.MaxRetries {
		job.RetryCount++
		
		// Exponential backoff: 5s, 10s, 20s
		delay := time.Duration(5*(1<<uint(job.RetryCount-1))) * time.Second
		
		log.Printf("🔄 Retry scheduled for %s -> %s in %v (attempt %d/%d)", 
			job.VideoID, job.Resolution, delay, job.RetryCount, job.MaxRetries)
		
		// Schedule retry after delay
		go func() {
			time.Sleep(delay)
			
			jobData, _ := json.Marshal(job)
			err := w.rabbitmq.Publish("", w.queueName, false, false, amqp.Publishing{
				ContentType:  "application/json",
				Body:         jobData,
				DeliveryMode: amqp.Persistent,
				Priority:     uint8(job.Priority),
			})
			
			if err != nil {
				log.Printf("❌ Failed to requeue retry: %v", err)
			} else {
				log.Printf("✅ Retry queued: %s -> %s", job.VideoID, job.Resolution)
			}
		}()
	} else {
		log.Printf("❌ Max retries exceeded for %s -> %s. Marking as failed.", job.VideoID, job.Resolution)
		
		// Mark video as failed in database
		w.db.Model(&models.Video{}).Where("id = ?", job.VideoID).Update("status", "failed")
	}
}

func (w *Worker) Start() {
	// Set QoS to process one message at a time (fair dispatch)
	err := w.rabbitmq.Qos(
		1,     // prefetch count
		0,     // prefetch size
		false, // global
	)
	if err != nil {
		log.Fatal("Failed to set QoS:", err)
	}

	msgs, err := w.rabbitmq.Consume(
		w.queueName, // queue
		"",          // consumer
		false,       // auto-ack
		false,       // exclusive
		false,       // no-local
		false,       // no-wait
		nil,         // args
	)
	if err != nil {
		log.Fatal("Failed to register consumer:", err)
	}

	log.Printf("🚀 Worker started on [%s] queue. Waiting for jobs...", w.queueName)

	for msg := range msgs {
		var job models.TranscodeJob
		json.Unmarshal(msg.Body, &job)

		log.Printf("📦 Received job: %s -> %s (priority: %d)", job.VideoID, job.Resolution, job.Priority)

		err := w.ProcessJob(job)
		if err != nil {
			log.Printf("❌ Job failed: %v", err)
			msg.Nack(false, false) // Don't requeue automatically
			w.handleRetry(job)     // Handle retry with backoff
		} else {
			log.Printf("✅ Job succeeded")
			msg.Ack(false)
		}
	}
}

func getScale(resolution string) string {
	scales := map[string]string{
		"1080p": "1920:1080",
		"720p":  "1280:720",
		"480p":  "854:480",
		"360p":  "640:360",
		"144p":  "256:144",
	}
	return scales[resolution]
}

func setupDatabase() *gorm.DB {
	dsn := "host=localhost user=admin password=password dbname=videos port=5432 sslmode=disable"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Fatal("Failed to connect to database:", err)
	}
	log.Println("Database connected")
	return db
}

func setupMinIO() *minio.Client {
	minioClient, err := minio.New("localhost:9000", &minio.Options{
		Creds:  credentials.NewStaticV4("minioadmin", "minioadmin", ""),
		Secure: false,
	})
	if err != nil {
		log.Fatal("Failed to connect to MinIO:", err)
	}
	log.Println("MinIO connected")
	return minioClient
}

func setupRabbitMQ() *amqp.Channel {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal("Failed to connect to RabbitMQ:", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal("Failed to open channel:", err)
	}
	log.Println("RabbitMQ connected")
	return ch
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: go run main.go [high|medium|low]")
	}

	queueType := os.Args[1]
	queueName := fmt.Sprintf("transcode-%s", queueType)

	log.Printf("Starting Worker for [%s] priority queue...", queueType)
	time.Sleep(5 * time.Second)

	db := setupDatabase()
	minioClient := setupMinIO()
	rabbitCh := setupRabbitMQ()

	worker := NewWorker(minioClient, db, rabbitCh, queueName)
	worker.Start()
}