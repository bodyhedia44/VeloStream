# 🎬 VeloStream

**VeloStream** is a high-performance, distributed video transcoding pipeline designed for efficient parallel processing and adaptive HLS streaming.

---

## 🏗 Architecture

The system follows a distributed microservices pattern:

- **Upload Service (Go)**: A REST API that handles multi-part video uploads, manages metadata in PostgreSQL, and dispatches transcoding jobs to RabbitMQ.
- **Worker Service (Go)**: Scalable transcode workers that consume jobs from priority queues and use **FFmpeg** to generate HLS segments.
- **Message Broker (RabbitMQ)**: Uses priority-based queues (`high`, `medium`, `low`) to ensure critical resolutions are processed first.
- **Object Storage (MinIO)**: S3-compatible storage for both raw uploads and processed HLS segments.
- **Database (PostgreSQL)**: Stores video records, statuses, and multi-resolution file paths.
- **Frontend**: A sleek, responsive web player with built-in quality switching.

---

## 🚀 Key Features

- ✅ **Distributed Transcoding**: Decoupled upload and processing for high scalability.
- ✅ **Priority Scheduler**: Smart queueing (720p/480p are prioritized for faster availability).
- ✅ **HLS Adaptive Streaming**: Seamless playback with multiple quality options.
- ✅ **Infrastructure-as-Code**: Ready-to-use Docker environment for backing services.
- ✅ **Real-time Tracking**: Monitor transcoding progress through the web interface.

---

## 🛠 Tech Stack

- **Languge**: Go (Golang)
- **Transcoding**: FFmpeg
- **Messaging**: RabbitMQ
- **Storage**: MinIO (S3 API)
- **Database**: PostgreSQL (GORM)
- **Frontend**: HTML5, Video.js

---

## 🏁 Getting Started

### Prerequisites

- Go 1.25+
- Docker & Docker Compose
- FFmpeg installed locally (for the Worker)

### Installation

1. **Clone the repository**:
   ```bash
   git clone <repository-url>
   cd velostream
   ```

2. **Spin up Infrastructure**:
   ```bash
   docker-compose up -d
   ```

3. **Start the Upload Service**:
   ```bash
   go run cmd/upload/main.go
   ```

4. **Start the Workers**:
   (In separate terminals for different priorities)
   ```bash
   go run cmd/worker/main.go high
   go run cmd/worker/main.go medium
   go run cmd/worker/main.go low
   ```

5. **Open the Player**:
   Open `frontend/index.html` in your browser.

---

## 🛡 License
MIT License.
