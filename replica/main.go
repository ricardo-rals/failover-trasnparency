// Replica Server — Failover Transparency
//
// Servidor de arquivos secundário. Pode ser executado em múltiplas máquinas
// ou portas diferentes. Expõe endpoints de saúde, listagem e download com
// suporte a Range Requests, permitindo que o coordinator retome transferências
// de qualquer ponto do arquivo.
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
	port     string        // porta de escuta da réplica
	filesDir string        // diretório com os arquivos a servir
	delay    time.Duration // delay artificial por chunk (para demonstração)
	name     string        // nome identificador desta réplica
)

// FileInfo contém metadados básicos de um arquivo disponível para download.
type FileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// main inicializa a réplica: lê flags de configuração, garante que o diretório
// de arquivos existe, registra as rotas e sobe o servidor HTTP.
func main() {
	flag.StringVar(&port, "port", "9001", "Port to listen on")
	flag.StringVar(&filesDir, "dir", "./shared/files", "Directory containing files to serve")
	flag.DurationVar(&delay, "delay", 100*time.Millisecond, "Delay per chunk sent (for demo purposes)")
	flag.StringVar(&name, "name", "", "Replica name (auto-detected if empty)")
	flag.Parse()

	if name == "" {
		name = "replica-" + port
	}

	// Cria o diretório de arquivos se não existir.
	if err := os.MkdirAll(filesDir, 0755); err != nil {
		log.Fatalf("[%s] Failed to create files directory: %v", name, err)
	}

	mux := http.NewServeMux()

	// GET /health — verificação de saúde usada pelo coordinator.
	mux.HandleFunc("/health", handleHealth)

	// GET /files — lista os arquivos disponíveis nesta réplica.
	mux.HandleFunc("/files", handleListFiles)

	// GET /download/{filename} — serve o arquivo com suporte a Range Requests.
	mux.HandleFunc("/download/", handleDownload)

	localIP := getLocalIP()

	log.Printf("╔══════════════════════════════════════════╗")
	log.Printf("║  REPLICA SERVER: %-24s║", name)
	log.Printf("║  Address: %-31s║", localIP+":"+port)
	log.Printf("║  Files:   %-31s║", filesDir)
	log.Printf("║  Delay:   %-31s║", delay.String())
	log.Printf("╚══════════════════════════════════════════╝")

	server := &http.Server{
		Addr:    ":" + port,
		Handler: corsMiddleware(mux), // aplica CORS em todas as rotas
	}

	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("[%s] Server failed: %v", name, err)
	}
}

// corsMiddleware adiciona os headers CORS necessários para que o coordinator
// (em host/porta diferente) possa fazer requisições a esta réplica via browser.
// Também responde OPTIONS (preflight) com 200 imediatamente.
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

// handleHealth responde ao health check do coordinator com status JSON.
// O coordinator usa este endpoint a cada `health-interval` para determinar
// se a réplica está online e elegível para receber requisições de download.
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

// handleListFiles lista todos os arquivos (não-diretórios) presentes em filesDir.
// O coordinator faz proxy desta listagem para o cliente via /api/files.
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

// handleDownload serve um arquivo com suporte completo a Range Requests (RFC 7233).
//
// Quando o coordinator faz failover, ele requisita o arquivo com o header
// "Range: bytes=N-" onde N é o byte onde o download anterior parou.
// Esta função posiciona o cursor do arquivo no byte N e envia apenas o restante,
// garantindo que o cliente receba o arquivo completo sem lacunas ou duplicações.
//
// Proteção contra path traversal: valida que o caminho resultante está dentro
// de filesDir antes de abrir o arquivo.
func handleDownload(w http.ResponseWriter, r *http.Request) {
	// Extrai o nome do arquivo da URL: /download/{filename}
	filename := strings.TrimPrefix(r.URL.Path, "/download/")
	if filename == "" {
		http.Error(w, "Filename required", http.StatusBadRequest)
		return
	}

	filePath := filepath.Join(filesDir, filepath.Clean(filename))

	// Proteção contra path traversal (ex: /download/../../etc/passwd).
	// Compara os caminhos absolutos para garantir que o arquivo está dentro de filesDir.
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

	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" {
		// ── RANGE REQUEST (retomada de download) ────────────────────────────
		// Formato esperado: "bytes=START-END" ou "bytes=START-"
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
			end = fileSize - 1 // sem END explícito: vai até o final do arquivo
		}

		if start >= fileSize || end >= fileSize || start > end {
			http.Error(w, "Range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		contentLength := end - start + 1

		// Posiciona o cursor do arquivo no byte inicial da faixa solicitada.
		file.Seek(start, io.SeekStart)

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		w.Header().Set("Content-Length", strconv.FormatInt(contentLength, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("X-Replica-Name", name) // identifica qual réplica atendeu
		w.WriteHeader(http.StatusPartialContent) // 206

		log.Printf("[%s] Range request: bytes %d-%d/%d for %s", name, start, end, fileSize, filename)

		sendWithDelay(w, file, contentLength)
	} else {
		// ── DOWNLOAD COMPLETO ────────────────────────────────────────────────
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("X-Replica-Name", name)
		w.WriteHeader(http.StatusOK) // 200

		log.Printf("[%s] Full download: %s (%d bytes)", name, filename, fileSize)

		sendWithDelay(w, file, fileSize)
	}
}

// sendWithDelay transmite totalBytes do arquivo para o cliente em chunks de 32KB.
// O delay configurável simula latência de rede para fins de demonstração.
//
// Detecção de desconexão: se w.Write() retornar erro, o coordinator fechou
// a conexão (ex: fez failover para outra réplica). Nesse caso, a função
// encerra silenciosamente, liberando recursos da goroutine do handler.
func sendWithDelay(w http.ResponseWriter, file *os.File, totalBytes int64) {
	flusher, canFlush := w.(http.Flusher)
	buf := make([]byte, 32*1024) // 32KB por chunk
	var sent int64

	for sent < totalBytes {
		// Calcula quantos bytes ler nesta iteração (pode ser menor no último chunk).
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
			// Coordinator fechou a conexão — encerra sem erro (comportamento esperado
			// durante failover: o coordinator abre nova conexão com outra réplica).
			log.Printf("[%s] Write error after %d bytes (client disconnected?): %v", name, sent, err)
			return
		}
		sent += int64(written)

		if canFlush {
			flusher.Flush() // envia o chunk imediatamente sem esperar buffer cheio
		}

		// Delay artificial para demonstrar o failover em câmera lenta.
		// Em produção, definir --delay=0 para máxima performance.
		if delay > 0 {
			time.Sleep(delay)
		}
	}

	log.Printf("[%s] Transfer complete: %d bytes sent", name, sent)
}

// getLocalIP retorna o primeiro endereço IPv4 não-loopback da máquina.
// Usado para exibir o endereço acessível na rede local ao iniciar o servidor.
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
