package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

var (
	port     string
	filesDir string
	delay    time.Duration
	name     string
)

// FileInfo represents a file available for download
type FileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

func main() {
	flag.StringVar(&port, "port", "9001", "Port to listen on")
	flag.StringVar(&filesDir, "dir", "./shared/files", "Directory containing files to serve")
	flag.DurationVar(&delay, "delay", 100*time.Millisecond, "Delay per chunk sent (for demo purposes)")
	flag.StringVar(&name, "name", "", "Replica name (auto-detected if empty)")
	flag.Parse()

	if name == "" {
		name = "replica-" + port
	}

	// Ensure files directory exists
	if err := os.MkdirAll(filesDir, 0755); err != nil {
		log.Fatalf("[%s] Failed to create files directory: %v", name, err)
	}

	mux := http.NewServeMux()

	// Health check endpoint
	mux.HandleFunc("/health", handleHealth)

	// List available files
	mux.HandleFunc("/files", handleListFiles)

	// Download file with Range Request support
	mux.HandleFunc("/download/", handleDownload)

	// Get local IP
	localIP := getLocalIP()

	log.Printf("╔══════════════════════════════════════════╗")
	log.Printf("║  REPLICA SERVER: %-24s║", name)
	log.Printf("║  Address: %-31s║", localIP+":"+port)
	log.Printf("║  Files:   %-31s║", filesDir)
	log.Printf("║  Delay:   %-31s║", delay.String())
	log.Printf("╚══════════════════════════════════════════╝")

	server := &http.Server{
		Addr:    ":" + port,
		Handler: corsMiddleware(mux),
	}

	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("[%s] Server failed: %v", name, err)
	}
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Range, Content-Type")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "ok",
		"name":   name,
		"ip":     getLocalIP(),
		"port":   port,
		"time":   time.Now().Format(time.RFC3339),
	})
}

func handleListFiles(w http.ResponseWriter, r *http.Request) {
	entries, err := os.ReadDir(filesDir)
	if err != nil {
		http.Error(w, "Failed to list files", http.StatusInternalServerError)
		return
	}

	var files []FileInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			info, err := entry.Info()
			if err != nil {
				continue
			}
			files = append(files, FileInfo{
				Name: entry.Name(),
				Size: info.Size(),
			})
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(files)
}

func handleDownload(w http.ResponseWriter, r *http.Request) {
	// Extract filename from path: /download/{filename}
	filename := strings.TrimPrefix(r.URL.Path, "/download/")
	if filename == "" {
		http.Error(w, "Filename required", http.StatusBadRequest)
		return
	}

	filePath := filepath.Join(filesDir, filepath.Clean(filename))

	// Security: prevent path traversal
	absFilesDir, _ := filepath.Abs(filesDir)
	absFilePath, _ := filepath.Abs(filePath)
	if !strings.HasPrefix(absFilePath, absFilesDir) {
		http.Error(w, "Invalid path", http.StatusForbidden)
		return
	}

	file, err := os.Open(filePath)
	if err != nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		http.Error(w, "Failed to stat file", http.StatusInternalServerError)
		return
	}

	fileSize := stat.Size()
	contentType := "application/octet-stream"

	// Handle Range Request
	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" {
		// Parse Range: bytes=START-END
		rangeStr := strings.TrimPrefix(rangeHeader, "bytes=")
		parts := strings.Split(rangeStr, "-")

		start, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			http.Error(w, "Invalid range", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		var end int64
		if len(parts) > 1 && parts[1] != "" {
			end, err = strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				http.Error(w, "Invalid range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
		} else {
			end = fileSize - 1
		}

		if start >= fileSize || end >= fileSize || start > end {
			http.Error(w, "Range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		contentLength := end - start + 1

		// Seek to start position
		file.Seek(start, io.SeekStart)

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		w.Header().Set("Content-Length", strconv.FormatInt(contentLength, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("X-Replica-Name", name)
		w.WriteHeader(http.StatusPartialContent)

		log.Printf("[%s] Range request: bytes %d-%d/%d for %s", name, start, end, fileSize, filename)

		sendWithDelay(w, file, contentLength)
	} else {
		// Full file request
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("X-Replica-Name", name)
		w.WriteHeader(http.StatusOK)

		log.Printf("[%s] Full download: %s (%d bytes)", name, filename, fileSize)

		sendWithDelay(w, file, fileSize)
	}
}

func sendWithDelay(w http.ResponseWriter, file *os.File, totalBytes int64) {
	flusher, canFlush := w.(http.Flusher)
	buf := make([]byte, 32*1024) // 32KB chunks
	var sent int64

	for sent < totalBytes {
		toRead := int64(len(buf))
		remaining := totalBytes - sent
		if toRead > remaining {
			toRead = remaining
		}

		n, err := file.Read(buf[:toRead])
		if err != nil {
			log.Printf("[%s] Read error after %d bytes: %v", name, sent, err)
			return
		}

		written, err := w.Write(buf[:n])
		if err != nil {
			log.Printf("[%s] Write error after %d bytes (client disconnected?): %v", name, sent, err)
			return
		}
		sent += int64(written)

		if canFlush {
			flusher.Flush()
		}

		if delay > 0 {
			time.Sleep(delay)
		}
	}

	log.Printf("[%s] Transfer complete: %d bytes sent", name, sent)
}

func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "127.0.0.1"
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "127.0.0.1"
}
