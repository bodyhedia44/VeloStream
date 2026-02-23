package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/streadway/amqp"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"video-pipeline/pkg/models"
)

type UploadService struct {
	db          *gorm.DB
	minio       *minio.Client
	rabbitmq    *amqp.Channel
}

func NewUploadService(db *gorm.DB, minioClient *minio.Client, rabbitCh *amqp.Channel) *UploadService {
	return &UploadService{
		db:       db,
		minio:    minioClient,
		rabbitmq: rabbitCh,
	}
}

// Get priority level for resolution
func getPriority(resolution string) int {
	priorities := map[string]int{
		"720p": 10, // Highest priority
		"480p": 10, // Highest priority
		"1080p": 5, // Mid priority
		"144p": 1,  // Low priority
		"360p": 1,  // Low priority
		"1440p": 1, // Low priority
		"2160p": 1, // Low priority
	}
	
	if priority, exists := priorities[resolution]; exists {
		return priority
	}
	return 1 // Default low priority
}

// Get queue name based on priority
func getQueueName(priority int) string {
	switch priority {
	case 10:
		return "transcode-high"   // 720p, 480p
	case 5:
		return "transcode-medium" // 1080p
	default:
		return "transcode-low"    // 144p, others
	}
}

func (s *UploadService) HandleUpload(w http.ResponseWriter, r *http.Request) {
	log.Println("Received upload request")

	err := r.ParseMultipartForm(100 << 20)
	if err != nil {
		http.Error(w, "File too large", http.StatusBadRequest)
		return
	}

	file, header, err := r.FormFile("video")
	if err != nil {
		http.Error(w, "Invalid file", http.StatusBadRequest)
		return
	}
	defer file.Close()

	videoID := uuid.New().String()
	objectPath := fmt.Sprintf("raw-videos/%s/original.mp4", videoID)

	log.Printf("Uploading video %s to MinIO...", videoID)

	_, err = s.minio.PutObject(context.Background(), "videos", objectPath, file, header.Size, minio.PutObjectOptions{
		ContentType: "video/mp4",
	})
	if err != nil {
		log.Printf("MinIO upload failed: %v", err)
		http.Error(w, "Upload failed", http.StatusInternalServerError)
		return
	}

	log.Printf("Video %s uploaded successfully", videoID)

	video := models.Video{
		ID:        videoID,
		UserID:    r.Header.Get("User-ID"),
		Title:     header.Filename,
		Status:    "uploaded",
		CreatedAt: time.Now(),
		Resolutions: []string{},
	}
	
	if err := s.db.Create(&video).Error; err != nil {
		log.Printf("Database save failed: %v", err)
		http.Error(w, "Database error", http.StatusInternalServerError)
		return
	}

	// Queue jobs with priority
	resolutions := []string{"720p", "480p", "1080p", "144p"}
	
	for _, res := range resolutions {
		priority := getPriority(res)
		queueName := getQueueName(priority)
		
		job := models.TranscodeJob{
			VideoID:    videoID,
			ObjectPath: objectPath,
			Resolution: res,
			Priority:   priority,
			RetryCount: 0,
			MaxRetries: 3, // Allow 3 retries
		}
		jobData, _ := json.Marshal(job)
		
		err = s.rabbitmq.Publish("", queueName, false, false, amqp.Publishing{
			ContentType:  "application/json",
			Body:         jobData,
			DeliveryMode: amqp.Persistent,
			Priority:     uint8(priority), // RabbitMQ native priority
		})
		
		if err != nil {
			log.Printf("Failed to queue job for %s: %v", res, err)
		} else {
			log.Printf("✅ Queued [%s] %s -> %s (priority: %d)", queueName, videoID, res, priority)
		}
	}

	s.db.Model(&video).Update("status", "processing")

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{
		"video_id": videoID,
		"status":   "processing",
		"message":  "Video uploaded and queued for transcoding",
	})
}

func (s *UploadService) GetPlaylist(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	videoID := vars["id"]

	log.Printf("Fetching playlist for video: %s", videoID)

	var video models.Video
	if err := s.db.First(&video, "id = ?", videoID).Error; err != nil {
		http.Error(w, "Video not found", http.StatusNotFound)
		return
	}

	if video.Status != "ready" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]string{
			"status":  video.Status,
			"message": "Video is still processing",
		})
		return
	}

	var videoFiles []models.VideoFile
	s.db.Where("video_id = ?", videoID).Find(&videoFiles)

	playlists := make(map[string]string)
	for _, vf := range videoFiles {
		url := fmt.Sprintf("http://localhost:9000/videos/%s", vf.ObjectPath)
		playlists[vf.Resolution] = url
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"video_id":   videoID,
		"title":      video.Title,
		"status":     video.Status,
		"playlists":  playlists,
	})
}

func (s *UploadService) GetVideoStatus(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	videoID := vars["id"]

	var video models.Video
	if err := s.db.First(&video, "id = ?", videoID).Error; err != nil {
		http.Error(w, "Video not found", http.StatusNotFound)
		return
	}

	var videoFiles []models.VideoFile
	s.db.Where("video_id = ?", videoID).Find(&videoFiles)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"video_id":       videoID,
		"title":          video.Title,
		"status":         video.Status,
		"created_at":     video.CreatedAt,
		"resolutions":    videoFiles,
	})
}

func setupDatabase() *gorm.DB {
	dsn := "host=localhost user=admin password=password dbname=videos port=5432 sslmode=disable"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Fatal("Failed to connect to database:", err)
	}

	db.AutoMigrate(&models.Video{}, &models.VideoFile{})
	
	log.Println("Database connected and migrated")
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

	ctx := context.Background()
	bucketName := "videos"
	exists, err := minioClient.BucketExists(ctx, bucketName)
	if err != nil {
		log.Fatal("Failed to check bucket:", err)
	}

	if !exists {
		err = minioClient.MakeBucket(ctx, bucketName, minio.MakeBucketOptions{})
		if err != nil {
			log.Fatal("Failed to create bucket:", err)
		}
		log.Println("Bucket 'videos' created")
	}

	policy := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": {"AWS": ["*"]},
				"Action": ["s3:GetObject"],
				"Resource": ["arn:aws:s3:::videos/processed-videos/*"]
			}
		]
	}`
	
	err = minioClient.SetBucketPolicy(ctx, bucketName, policy)
	if err != nil {
		log.Printf("Warning: Could not set bucket policy: %v", err)
	} else {
		log.Println("Bucket policy set to allow public access")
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

	// Declare priority queues
	queues := []struct {
		name     string
		priority bool
	}{
		{"transcode-high", true},
		{"transcode-medium", true},
		{"transcode-low", true},
	}

	for _, q := range queues {
		args := amqp.Table{}
		if q.priority {
			args["x-max-priority"] = int32(10) // Enable priority 0-10
		}
		
		_, err = ch.QueueDeclare(
			q.name, // name
			true,   // durable
			false,  // delete when unused
			false,  // exclusive
			false,  // no-wait
			args,   // arguments
		)
		if err != nil {
			log.Fatalf("Failed to declare queue %s: %v", q.name, err)
		}
		log.Printf("✅ Queue declared: %s (priority: %v)", q.name, q.priority)
	}

	log.Println("RabbitMQ connected with priority queues")
	return ch
}

func enableCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, User-ID")
		
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		
		next.ServeHTTP(w, r)
	})
}

func main() {
	log.Println("Starting Upload Service with Priority Queues...")

	db := setupDatabase()
	minioClient := setupMinIO()
	rabbitCh := setupRabbitMQ()

	service := NewUploadService(db, minioClient, rabbitCh)

	r := mux.NewRouter()
	r.HandleFunc("/upload", service.HandleUpload).Methods("POST")
	r.HandleFunc("/videos/{id}/playlist", service.GetPlaylist).Methods("GET")
	r.HandleFunc("/videos/{id}/status", service.GetVideoStatus).Methods("GET")
	r.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
	}).Methods("GET")

	handler := enableCORS(r)

	log.Println("Upload service running on :8080 with priority scheduler")
	log.Fatal(http.ListenAndServe(":8080", handler))
}
