package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

func serveHTML(file string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, staticDir+"/"+file)
	}
}

// ============================================================
// TYPES
// ============================================================

type Replica struct {
	Name    string `json:"name"`
	Address string `json:"address"`
	Healthy bool   `json:"healthy"`
	mu      sync.RWMutex
}

type ProgressUpdate struct {
	Type           string  `json:"type"`
	FileName       string  `json:"fileName,omitempty"`
	BytesReceived  int64   `json:"bytesReceived,omitempty"`
	TotalBytes     int64   `json:"totalBytes,omitempty"`
	Percent        float64 `json:"percent,omitempty"`
	CurrentReplica string  `json:"currentReplica,omitempty"`
	Message        string  `json:"message,omitempty"`
	Level          string  `json:"level,omitempty"`
}

type FileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// ============================================================
// SSE BROKER (replaces WebSocket)
// ============================================================

type SSEBroker struct {
	clients    map[chan []byte]bool
	register   chan chan []byte
	unregister chan chan []byte
	broadcast  chan []byte
	mu         sync.RWMutex
}

func NewSSEBroker() *SSEBroker {
	b := &SSEBroker{
		clients:    make(map[chan []byte]bool),
		register:   make(chan chan []byte),
		unregister: make(chan chan []byte),
		broadcast:  make(chan []byte, 256),
	}
	go b.run()
	return b
}

func (b *SSEBroker) run() {
	for {
		select {
		case client := <-b.register:
			b.mu.Lock()
			b.clients[client] = true
			b.mu.Unlock()
		case client := <-b.unregister:
			b.mu.Lock()
			if _, ok := b.clients[client]; ok {
				delete(b.clients, client)
				close(client)
			}
			b.mu.Unlock()
		case msg := <-b.broadcast:
			b.mu.RLock()
			for client := range b.clients {
				select {
				case client <- msg:
				default:
					// skip slow clients
				}
			}
			b.mu.RUnlock()
		}
	}
}

// ============================================================
// GLOBALS
// ============================================================

type ActiveDownload struct {
	FileName       string
	BytesReceived  int64
	TotalBytes     int64
	CurrentReplica string
	Active         bool
}

var (
	port             string
	staticDir        string
	healthInterval   time.Duration
	replicas         []*Replica
	replicasMu       sync.RWMutex
	broker           *SSEBroker
	activeDownload   ActiveDownload
	activeDownloadMu sync.RWMutex
)

// ============================================================
// MAIN
// ============================================================

func main() {
	var replicaAddrs string

	flag.StringVar(&port, "port", "8080", "Coordinator port")
	flag.StringVar(&staticDir, "static", "./static", "Static files directory")
	flag.StringVar(&replicaAddrs, "replicas", "", "Comma-separated replica addresses (host:port,host:port)")
	flag.DurationVar(&healthInterval, "health-interval", 2*time.Second, "Health check interval")
	flag.Parse()

	if replicaAddrs == "" {
		log.Fatal("ERROR: --replicas flag required. Example: --replicas 192.168.1.10:9001,192.168.1.11:9001")
	}

	for _, addr := range strings.Split(replicaAddrs, ",") {
		addr = strings.TrimSpace(addr)
		if addr != "" {
			replicas = append(replicas, &Replica{
				Name:    "replica-" + addr,
				Address: addr,
				Healthy: false,
			})
		}
	}

	broker = NewSSEBroker()

	go healthChecker()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/files", handleAPIFiles)
	mux.HandleFunc("/api/replicas", handleAPIReplicas)
	mux.HandleFunc("/api/download/", handleAPIDownload)
	mux.HandleFunc("/events", handleSSE)
	mux.HandleFunc("/admin", serveHTML("admin.html"))
	mux.HandleFunc("/user", serveHTML("user.html"))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/user", http.StatusFound)
			return
		}
		http.FileServer(http.Dir(staticDir)).ServeHTTP(w, r)
	})

	localIP := getLocalIP()

	log.Printf("╔══════════════════════════════════════════════╗")
	log.Printf("║  COORDINATOR SERVER                          ║")
	log.Printf("║  Address:  %-34s║", localIP+":"+port)
	log.Printf("║  Admin:    %-34s║", "http://"+localIP+":"+port+"/admin")
	log.Printf("║  User:     %-34s║", "http://"+localIP+":"+port+"/user")
	log.Printf("║  Replicas: %-34s║", strconv.Itoa(len(replicas))+" configured")
	log.Printf("╚══════════════════════════════════════════════╝")

	for _, r := range replicas {
		log.Printf("  → Replica: %s", r.Address)
	}

	if err := (&http.Server{Addr: ":" + port, Handler: mux}).ListenAndServe(); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}

// ============================================================
// SSE HANDLER
// ============================================================

func handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	client := make(chan []byte, 64)
	broker.register <- client

	defer func() {
		broker.unregister <- client
	}()

	// Send initial replica statuses
	for _, rep := range replicas {
		rep.mu.RLock()
		status := "ONLINE"
		level := "success"
		if !rep.Healthy {
			status = "OFFLINE"
			level = "warn"
		}
		rep.mu.RUnlock()
		data, _ := json.Marshal(ProgressUpdate{
			Type:    "log",
			Message: fmt.Sprintf("Réplica %s: %s", rep.Address, status),
			Level:   level,
		})
		fmt.Fprintf(w, "data: %s\n\n", data)
		flusher.Flush()
	}

	// Send current download state if active
	activeDownloadMu.RLock()
	if activeDownload.Active && activeDownload.TotalBytes > 0 {
		pct := float64(activeDownload.BytesReceived) / float64(activeDownload.TotalBytes) * 100
		data, _ := json.Marshal(ProgressUpdate{
			Type:           "progress",
			FileName:       activeDownload.FileName,
			BytesReceived:  activeDownload.BytesReceived,
			TotalBytes:     activeDownload.TotalBytes,
			Percent:        pct,
			CurrentReplica: activeDownload.CurrentReplica,
		})
		fmt.Fprintf(w, "data: %s\n\n", data)
		flusher.Flush()
	}
	activeDownloadMu.RUnlock()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-client:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", msg)
			flusher.Flush()
		}
	}
}

// ============================================================
// HEALTH CHECKER
// ============================================================

func healthChecker() {
	client := &http.Client{Timeout: 2 * time.Second}

	for {
		for _, r := range replicas {
			go func(rep *Replica) {
				resp, err := client.Get("http://" + rep.Address + "/health")
				rep.mu.Lock()
				wasHealthy := rep.Healthy
				if err != nil || resp.StatusCode != 200 {
					rep.Healthy = false
					if wasHealthy {
						broadcastLog("warn", fmt.Sprintf("Réplica %s ficou OFFLINE", rep.Address), "coordinator")
					}
				} else {
					rep.Healthy = true
					if !wasHealthy {
						broadcastLog("success", fmt.Sprintf("Réplica %s está ONLINE", rep.Address), "coordinator")
					}
				}
				rep.mu.Unlock()
				if resp != nil {
					resp.Body.Close()
				}
			}(r)
		}
		time.Sleep(healthInterval)
	}
}

func getHealthyReplica(exclude string) *Replica {
	replicasMu.RLock()
	defer replicasMu.RUnlock()

	for _, r := range replicas {
		r.mu.RLock()
		healthy := r.Healthy
		addr := r.Address
		r.mu.RUnlock()
		if healthy && addr != exclude {
			return r
		}
	}
	return nil
}

func getFirstHealthyReplica() *Replica {
	return getHealthyReplica("")
}

// ============================================================
// API HANDLERS
// ============================================================

func handleAPIFiles(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	rep := getFirstHealthyReplica()
	if rep == nil {
		json.NewEncoder(w).Encode([]FileInfo{})
		return
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + rep.Address + "/files")
	if err != nil {
		json.NewEncoder(w).Encode([]FileInfo{})
		return
	}
	defer resp.Body.Close()

	var files []FileInfo
	json.NewDecoder(resp.Body).Decode(&files)
	json.NewEncoder(w).Encode(files)
}

func handleAPIReplicas(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	type ReplicaStatus struct {
		Name    string `json:"name"`
		Address string `json:"address"`
		Healthy bool   `json:"healthy"`
	}

	var statuses []ReplicaStatus
	for _, rep := range replicas {
		rep.mu.RLock()
		statuses = append(statuses, ReplicaStatus{
			Name:    rep.Name,
			Address: rep.Address,
			Healthy: rep.Healthy,
		})
		rep.mu.RUnlock()
	}

	json.NewEncoder(w).Encode(statuses)
}

func handleAPIDownload(w http.ResponseWriter, r *http.Request) {
	filename := strings.TrimPrefix(r.URL.Path, "/api/download/")
	if filename == "" {
		http.Error(w, "Filename required", http.StatusBadRequest)
		return
	}

	broadcastLog("info", fmt.Sprintf("Download solicitado: %s", filename), "coordinator")

	currentReplica := getFirstHealthyReplica()
	if currentReplica == nil {
		broadcastLog("error", "Nenhuma réplica disponível!", "coordinator")
		http.Error(w, "No healthy replicas", http.StatusServiceUnavailable)
		return
	}

	broadcastLog("info", fmt.Sprintf("Conectando à réplica %s", currentReplica.Address), "coordinator")

	// Get file size via HEAD
	headClient := &http.Client{Timeout: 5 * time.Second}
	headResp, err := headClient.Head("http://" + currentReplica.Address + "/download/" + filename)
	if err != nil {
		broadcastLog("error", fmt.Sprintf("Falha ao obter info: %v", err), "coordinator")
		http.Error(w, "Failed to get file info", http.StatusInternalServerError)
		return
	}
	headResp.Body.Close()

	totalSize, _ := strconv.ParseInt(headResp.Header.Get("Content-Length"), 10, 64)

	// Support Range requests from the browser (pause/resume)
	var startByte int64
	if rangeReq := r.Header.Get("Range"); rangeReq != "" {
		rangeStr := strings.TrimPrefix(rangeReq, "bytes=")
		parts := strings.SplitN(rangeStr, "-", 2)
		startByte, _ = strconv.ParseInt(parts[0], 10, 64)
	}

	if startByte > 0 && totalSize > 0 {
		pct := float64(startByte) / float64(totalSize) * 100
		broadcastLog("info", fmt.Sprintf("Download retomado: %s a partir do byte %d (%.1f%%)", filename, startByte, pct), "coordinator")
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	w.Header().Set("Accept-Ranges", "bytes")
	if startByte > 0 {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", startByte, totalSize-1, totalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize-startByte, 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
	}

	flusher, canFlush := w.(http.Flusher)

	bytesReceived := startByte
	buf := make([]byte, 32*1024)

	// Stream client: connection/header timeouts only — no global timeout so large files don't get cut
	streamClient := &http.Client{
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ResponseHeaderTimeout: 5 * time.Second,
		},
	}

	broadcastProgress("progress", filename, bytesReceived, totalSize, currentReplica.Address)

	for bytesReceived < totalSize {
		rangeHeader := fmt.Sprintf("bytes=%d-%d", bytesReceived, totalSize-1)

		req, _ := http.NewRequest("GET", "http://"+currentReplica.Address+"/download/"+filename, nil)
		req.Header.Set("Range", rangeHeader)

		resp, err := streamClient.Do(req)

		if err != nil {
			// FAILOVER
			broadcastLog("error", fmt.Sprintf("CONEXÃO PERDIDA com %s no byte %d/%d",
				currentReplica.Address, bytesReceived, totalSize), "coordinator")
			broadcastProgress("failover", filename, bytesReceived, totalSize, currentReplica.Address)

			failedAddr := currentReplica.Address
			newReplica := findAlternateReplica(failedAddr)

			if newReplica == nil {
				activeDownloadMu.Lock()
				activeDownload = ActiveDownload{}
				activeDownloadMu.Unlock()
				broadcastLog("error", "FALHA TOTAL: Nenhuma réplica disponível!", "coordinator")
				broadcastProgress("error", filename, bytesReceived, totalSize, "")
				return
			}

			currentReplica = newReplica
			broadcastLog("success", fmt.Sprintf("FAILOVER: Reconectando à %s byte %d",
				currentReplica.Address, bytesReceived), "coordinator")
			broadcastProgress("failover", filename, bytesReceived, totalSize, currentReplica.Address)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		// Stream data
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				written, writeErr := w.Write(buf[:n])
				if writeErr != nil {
					// Client disconnected / cancelled
					resp.Body.Close()
					activeDownloadMu.Lock()
					activeDownload = ActiveDownload{}
					activeDownloadMu.Unlock()
					broadcastLog("info", fmt.Sprintf("Download cancelado: %s em %d/%d bytes", filename, bytesReceived, totalSize), "coordinator")
					broadcastProgress("cancelled", filename, bytesReceived, totalSize, "")
					return
				}
				bytesReceived += int64(written)
				if canFlush {
					flusher.Flush()
				}
				// Detect client disconnection via context (more reliable than writeErr)
				if r.Context().Err() != nil {
					resp.Body.Close()
					activeDownloadMu.Lock()
					activeDownload = ActiveDownload{}
					activeDownloadMu.Unlock()
					broadcastLog("info", fmt.Sprintf("Download cancelado: %s em %d/%d bytes", filename, bytesReceived, totalSize), "coordinator")
					broadcastProgress("cancelled", filename, bytesReceived, totalSize, "")
					return
				}
				activeDownloadMu.Lock()
				activeDownload = ActiveDownload{
					FileName: filename, BytesReceived: bytesReceived,
					TotalBytes: totalSize, CurrentReplica: currentReplica.Address, Active: true,
				}
				activeDownloadMu.Unlock()
				broadcastProgress("progress", filename, bytesReceived, totalSize, currentReplica.Address)
			}

			if readErr != nil {
				resp.Body.Close()
				if readErr == io.EOF {
					break
				}
				broadcastLog("error", fmt.Sprintf("ERRO DE LEITURA: %v", readErr), "coordinator")
				break
			}
		}

		if bytesReceived >= totalSize {
			break
		}

		// Partial failure - try failover
		if bytesReceived < totalSize {
			broadcastLog("warn", fmt.Sprintf("Parcial: %d/%d bytes. Failover...", bytesReceived, totalSize), "coordinator")
			failedAddr := currentReplica.Address
			newReplica := findAlternateReplica(failedAddr)

			if newReplica == nil {
				broadcastLog("error", "Sem réplicas!", "coordinator")
				return
			}

			currentReplica = newReplica
			broadcastLog("success", fmt.Sprintf("FAILOVER: Continuando de %s byte %d",
				currentReplica.Address, bytesReceived), "coordinator")
			time.Sleep(500 * time.Millisecond)
		}
	}

	activeDownloadMu.Lock()
	activeDownload = ActiveDownload{}
	activeDownloadMu.Unlock()

	broadcastLog("success", fmt.Sprintf("Download completo: %s (%s)", filename, formatBytes(totalSize)), "coordinator")
	broadcastProgress("complete", filename, totalSize, totalSize, currentReplica.Address)
}

func findAlternateReplica(failedAddr string) *Replica {
	newReplica := getHealthyReplica(failedAddr)
	if newReplica != nil {
		return newReplica
	}

	maxRetries := 30
	for retries := 0; retries < maxRetries && newReplica == nil; retries++ {
		if retries < 5 {
			broadcastLog("warn", fmt.Sprintf("Buscando réplica alternativa... tentativa %d/%d", retries+1, maxRetries), "coordinator")
			newReplica = getHealthyReplica(failedAddr)
		} else {
			broadcastLog("warn", fmt.Sprintf("Aguardando qualquer réplica... tentativa %d/%d", retries+1, maxRetries), "coordinator")
			newReplica = getFirstHealthyReplica()
		}
		if newReplica == nil {
			time.Sleep(2 * time.Second)
		}
	}
	return newReplica
}

// ============================================================
// BROADCAST
// ============================================================

func broadcastMsg(update ProgressUpdate) {
	data, _ := json.Marshal(update)
	broker.broadcast <- data
}

func broadcastLog(level, message, source string) {
	log.Printf("[%s][%s] %s", source, level, message)
	broadcastMsg(ProgressUpdate{
		Type:    "log",
		Message: message,
		Level:   level,
	})
}

func broadcastProgress(msgType, filename string, received, total int64, replica string) {
	var percent float64
	if total > 0 {
		percent = float64(received) / float64(total) * 100
	}
	broadcastMsg(ProgressUpdate{
		Type:           msgType,
		FileName:       filename,
		BytesReceived:  received,
		TotalBytes:     total,
		Percent:        percent,
		CurrentReplica: replica,
	})
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

// ============================================================
// UTILS
// ============================================================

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
