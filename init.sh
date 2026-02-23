#!/bin/bash

set -e

ROOT_DIR="video-platform"

echo "🚀 Initializing Go project structure: $ROOT_DIR"

# Create root directory
mkdir -p "$ROOT_DIR"
cd "$ROOT_DIR"

# Root files
touch docker-compose.yml
touch go.mod
touch go.sum

# cmd services
mkdir -p cmd/upload
mkdir -p cmd/worker

touch cmd/upload/main.go
touch cmd/worker/main.go

# pkg shared models
mkdir -p pkg/models
touch pkg/models/models.go

echo "✅ Project structure created successfully!"

# Optional: tree view (if tree is installed)
if command -v tree &> /dev/null; then
  echo
  tree
fi
