// Coordinator Server — Failover Transparency
//
// Ponto central do sistema. Recebe requisições de download do cliente,
// gerencia as réplicas disponíveis, faz streaming dos dados e executa
// failover automático quando uma réplica cai.
package main

import (
	"context"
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

// serveHTML retorna um handler que serve um arquivo HTML estático do diretório configurado.
// Usado para servir as interfaces /admin e /user.
func serveHTML(file string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, staticDir+"/"+file)
	}
}

// ============================================================
// TYPES
// ============================================================

// Replica representa um servidor de arquivos secundário.
// Cada réplica tem seu próprio mutex para que checagens de saúde
// concorrentes não causem condições de corrida ao atualizar Healthy.
type Replica struct {
	Name    string `json:"name"`
	Address string `json:"address"`
	Healthy bool   `json:"healthy"`
	mu      sync.RWMutex
}

// ProgressUpdate é a estrutura JSON enviada ao cliente via SSE.
// O campo Type define o significado da mensagem:
//   - "log"      → mensagem de status (info/warn/error/success)
//   - "progress" → atualização de progresso do download
//   - "failover" → troca de réplica em andamento
//   - "complete" → download concluído
//   - "cancelled"→ download cancelado pelo cliente
//   - "error"    → falha irrecuperável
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

// FileInfo é retornado pelo endpoint /api/files com metadados básicos de cada arquivo.
type FileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// deadlineConn envolve net.Conn e reseta o read deadline antes de cada Read.
//
// Problema que resolve: quando uma réplica perde a conexão (cabo desconectado),
// resp.Body.Read() bloqueia indefinidamente — o SO não sabe que a conexão morreu
// até que os keepalive probes TCP falhem, o que pode levar minutos.
//
// Com deadlineConn, cada Read tem um prazo máximo (readTimeout). Se nenhum dado
// chegar nesse intervalo, o Read retorna erro de timeout, o loop de streaming
// detecta a falha e aciona o failover para outra réplica imediatamente.
type deadlineConn struct {
	net.Conn
	readTimeout time.Duration
}

// Read reseta o deadline a cada chamada, transformando o timeout em "tempo máximo
// de inatividade" em vez de "tempo total da conexão". Isso permite arquivos grandes
// sem cortar a transferência, mas detecta silêncio prolongado na rede.
func (c *deadlineConn) Read(b []byte) (int, error) {
	c.Conn.SetReadDeadline(time.Now().Add(c.readTimeout))
	return c.Conn.Read(b)
}

// ============================================================
// SSE BROKER
// ============================================================

// SSEBroker implementa pub/sub via Server-Sent Events.
// Mantém um mapa de clientes conectados e distribui mensagens para todos.
// Usa channels internos para serializar register/unregister e evitar locks
// na goroutine principal de broadcast.
type SSEBroker struct {
	clients    map[chan []byte]bool // conjunto de clientes conectados
	register   chan chan []byte     // canal para registrar novo cliente
	unregister chan chan []byte     // canal para remover cliente desconectado
	broadcast  chan []byte          // mensagens a distribuir (buffered: 256)
	mu         sync.RWMutex
}

// NewSSEBroker cria o broker e inicia sua goroutine de evento em background.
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

// run é o loop central do broker. Roda em goroutine dedicada e processa
// três tipos de eventos via select:
//   - Registro de novo cliente SSE
//   - Remoção de cliente desconectado
//   - Broadcast de mensagem para todos os clientes
//
// O envio para cada cliente usa select com default (non-blocking) para não
// bloquear o broadcast caso um cliente esteja lento.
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
				close(client) // sinaliza fim para o handler SSE
			}
			b.mu.Unlock()

		case msg := <-b.broadcast:
			b.mu.RLock()
			for client := range b.clients {
				select {
				case client <- msg:
				default:
					// cliente lento: descarta a mensagem para não bloquear os demais
				}
			}
			b.mu.RUnlock()
		}
	}
}

// ============================================================
// GLOBALS
// ============================================================

// ActiveDownload armazena o estado do download em curso.
// É consultado pelo handleSSE para sincronizar novos clientes que se conectam
// durante um download já iniciado (envio do estado atual imediato).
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
	streamTimeout    time.Duration // Timeout para inatividade durante streaming (detecção de falha)
	replicas         []*Replica
	replicasMu       sync.RWMutex
	broker           *SSEBroker
	activeDownload   ActiveDownload
	activeDownloadMu sync.RWMutex // protege activeDownload contra acesso concorrente
)

// ============================================================
// MAIN
// ============================================================

// main inicializa o coordinator: lê flags de configuração, registra as réplicas,
// sobe o broker SSE, inicia o health checker em background e sobe o servidor HTTP.
func main() {
	var replicaAddrs string

	flag.StringVar(&port, "port", "8080", "Coordinator port")
	flag.StringVar(&staticDir, "static", "./static", "Static files directory")
	flag.StringVar(&replicaAddrs, "replicas", "", "Comma-separated replica addresses (host:port,host:port)")
	flag.DurationVar(&healthInterval, "health-interval", 2*time.Second, "Health check interval")
	flag.DurationVar(&streamTimeout, "stream-timeout", 5*time.Second, "Read inactivity timeout for streaming (failover detection)")
	flag.Parse()

	if replicaAddrs == "" {
		log.Fatal("ERROR: --replicas flag required. Example: --replicas 192.168.1.10:9001,192.168.1.11:9001")
	}

	// Converte a lista de endereços separada por vírgula em objetos Replica.
	// Todas começam como Healthy=false até a primeira checagem de saúde confirmar.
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

	// Inicia monitoramento contínuo das réplicas em goroutine separada.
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

// handleSSE abre uma conexão Server-Sent Events com o cliente.
// Ao conectar, envia imediatamente:
//   1. Status atual de cada réplica (online/offline)
//   2. Estado do download em curso (se houver), para sincronizar a UI
//
// Depois fica em loop aguardando mensagens do broker ou desconexão do cliente.
// O defer garante que o canal do cliente seja removido do broker ao desconectar.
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

	// Cria canal dedicado para este cliente e o registra no broker.
	client := make(chan []byte, 64)
	broker.register <- client
	defer func() {
		broker.unregister <- client
	}()

	// Envia o status atual de cada réplica para sincronizar a UI do cliente recém-conectado.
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

	// Se há um download em andamento, envia o progresso atual para o cliente
	// que acabou de se conectar — evita que a barra de progresso apareça em branco.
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

	// Loop principal: aguarda mensagens do broker ou fechamento da conexão HTTP.
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			// Cliente fechou a conexão (navegador fechado, aba recarregada etc.)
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

// healthChecker verifica continuamente a saúde de todas as réplicas.
// Roda em goroutine permanente e dispara uma goroutine por réplica a cada ciclo,
// permitindo checagens paralelas. O intervalo é configurável via --health-interval.
//
// Quando uma réplica muda de estado (online→offline ou vice-versa),
// o evento é transmitido via SSE para todos os clientes conectados.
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
						// Réplica acabou de cair — notifica todos os clientes SSE.
						broadcastLog("warn", fmt.Sprintf("Réplica %s ficou OFFLINE", rep.Address), "coordinator")
					}
				} else {
					rep.Healthy = true
					if !wasHealthy {
						// Réplica voltou — notifica todos os clientes SSE.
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

// getHealthyReplica retorna a primeira réplica saudável excluindo o endereço informado.
// Usado no failover para escolher uma réplica diferente da que falhou.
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

// getFirstHealthyReplica retorna qualquer réplica saudável, sem exclusão.
// Usado para escolher a réplica inicial de um download.
func getFirstHealthyReplica() *Replica {
	return getHealthyReplica("")
}

// ============================================================
// API HANDLERS
// ============================================================

// handleAPIFiles faz proxy da listagem de arquivos: consulta uma réplica saudável
// e repassa o JSON resultante para o cliente. Retorna lista vazia se não há réplica disponível.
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

// handleAPIReplicas retorna o status atual de todas as réplicas configuradas.
// Usado pela UI para exibir o painel de estado das réplicas.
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

// handleAPIDownload é o handler principal de download com failover transparente.
//
// Fluxo:
//  1. Escolhe uma réplica saudável inicial
//  2. Obtém o tamanho do arquivo via HEAD request
//  3. Suporta Range requests do navegador (para retomada de download pausado)
//  4. Loop externo: faz Range requests à réplica atual, a partir de bytesReceived
//  5. Loop interno: lê chunks do body e escreve para o cliente
//  6. Se a conexão com a réplica falhar (erro de leitura ou timeout), aciona failover
//  7. O failover busca outra réplica e retoma do mesmo byte — transparente para o cliente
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

	// HEAD request para obter o tamanho total do arquivo antes de começar.
	// Necessário para montar os headers Content-Length e Content-Range corretamente.
	headClient := &http.Client{Timeout: 5 * time.Second}
	headResp, err := headClient.Head("http://" + currentReplica.Address + "/download/" + filename)
	if err != nil {
		broadcastLog("error", fmt.Sprintf("Falha ao obter info: %v", err), "coordinator")
		http.Error(w, "Failed to get file info", http.StatusInternalServerError)
		return
	}
	headResp.Body.Close()

	totalSize, _ := strconv.ParseInt(headResp.Header.Get("Content-Length"), 10, 64)

	// Suporte a Range requests do navegador: permite que o cliente retome um download
	// a partir de um byte específico (ex: após reconexão ou pausa manual).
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

	// Monta headers de resposta. Se for retomada parcial, usa 206 Partial Content.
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
	buf := make([]byte, 32*1024) // buffer de 32KB por chunk

	// streamClient: sem timeout global (evita cortar arquivos grandes),
	// mas usa deadlineConn para detectar inatividade na leitura do body.
	// Se nenhum dado chegar em streamTimeout (padrão 10s), o Read retorna erro
	// e o failover é ativado imediatamente. TCP keepalive probes em 10s complementam
	// a detecção, aceleranado a identificação de cabos desconectados.
	streamClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				d := &net.Dialer{
					Timeout:   5 * time.Second,  // timeout para estabelecer a conexão TCP
					KeepAlive: 5 * time.Second, // probes TCP keepalive mais agressivos (detectam falhas via OS)
				}
				conn, err := d.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				// Envolve a conexão com deadlineConn: qualquer Read que fique
			// mais de streamTimeout sem dados retorna erro de timeout → failover imediato.
			return &deadlineConn{Conn: conn, readTimeout: streamTimeout}, nil
			},
			ResponseHeaderTimeout: 5 * time.Second, // tempo máximo para receber os headers HTTP
		},
	}

	broadcastProgress("progress", filename, bytesReceived, totalSize, currentReplica.Address)

	// ── LOOP EXTERNO ─────────────────────────────────────────────────────────
	// Cada iteração faz um Range request à réplica atual, a partir de bytesReceived.
	// Se a réplica falhar (erro de conexão ou leitura), aciona failover e continua.
	for bytesReceived < totalSize {
		rangeHeader := fmt.Sprintf("bytes=%d-%d", bytesReceived, totalSize-1)

		req, _ := http.NewRequest("GET", "http://"+currentReplica.Address+"/download/"+filename, nil)
		req.Header.Set("Range", rangeHeader)

		resp, err := streamClient.Do(req)

		if err != nil {
			// Falha ao conectar à réplica (timeout de conexão, réplica offline etc.)
			// → aciona failover imediato para outra réplica.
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

		// ── LOOP INTERNO ─────────────────────────────────────────────────────
		// Lê chunks do body da réplica e os escreve diretamente na resposta ao cliente.
		// Qualquer erro de leitura (timeout, conexão interrompida) rompe o loop
		// e dispara o failover no loop externo.
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				written, writeErr := w.Write(buf[:n])
				if writeErr != nil {
					// Cliente (navegador) fechou a conexão ou cancelou o download.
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
					flusher.Flush() // envia dados ao cliente sem esperar o buffer cheio
				}

				// Verificação dupla de cancelamento via context HTTP.
				// Mais confiável que writeErr em alguns cenários de rede.
				if r.Context().Err() != nil {
					resp.Body.Close()
					activeDownloadMu.Lock()
					activeDownload = ActiveDownload{}
					activeDownloadMu.Unlock()
					broadcastLog("info", fmt.Sprintf("Download cancelado: %s em %d/%d bytes", filename, bytesReceived, totalSize), "coordinator")
					broadcastProgress("cancelled", filename, bytesReceived, totalSize, "")
					return
				}

				// Atualiza estado global do download (consultado pelo handleSSE
				// para sincronizar novos clientes que se conectam durante o download).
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
					// Chunk concluído normalmente — sai do loop interno.
					break
				}
				// Erro de leitura (timeout de deadlineConn, reset de conexão etc.)
				// → sai do loop interno e o loop externo tratará o failover.
				broadcastLog("error", fmt.Sprintf("ERRO DE LEITURA: %v", readErr), "coordinator")
				broadcastLog("warn", fmt.Sprintf("Connection lost to %s, starting failover...", currentReplica.Address), "coordinator")
				break
			}
		}

		if bytesReceived >= totalSize {
			break // download concluído
		}

		// Transferência parcial: a réplica enviou menos bytes que o esperado.
		// Aciona failover para continuar de onde parou.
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

	// Limpa estado global ao terminar.
	activeDownloadMu.Lock()
	activeDownload = ActiveDownload{}
	activeDownloadMu.Unlock()

	broadcastLog("success", fmt.Sprintf("Download completo: %s (%s)", filename, formatBytes(totalSize)), "coordinator")
	broadcastProgress("complete", filename, totalSize, totalSize, currentReplica.Address)
}

// findAlternateReplica tenta encontrar uma réplica saudável diferente de failedAddr.
//
// Estratégia de retry em dois estágios:
//  - Tentativas 1–5:  busca réplica diferente da que falhou (failover real)
//  - Tentativas 6–30: aceita qualquer réplica saudável, inclusive a que falhou
//    se ela se recuperou (útil quando há apenas uma réplica e a internet voltou)
//
// Entre tentativas, aguarda 0.5 segundos. Tempo máximo total: ~15 segundos.
// Retorna nil se nenhuma réplica estiver disponível após todas as tentativas.
func findAlternateReplica(failedAddr string) *Replica {
	maxRetries := 30
	for attempt := 1; attempt <= maxRetries; attempt++ {
		var newReplica *Replica
		
		// Log ANTES de tentar encontrar réplica
		if attempt <= 5 {
			broadcastLog("warn", fmt.Sprintf("Attempting failover (stage 1) - attempt %d/%d: searching for alternative replica...", attempt, maxRetries), "coordinator")
			newReplica = getHealthyReplica(failedAddr)
		} else {
			broadcastLog("warn", fmt.Sprintf("Attempting failover (stage 2) - attempt %d/%d: searching for any healthy replica...", attempt, maxRetries), "coordinator")
			newReplica = getFirstHealthyReplica()
		}

		if newReplica != nil {
			broadcastLog("success", fmt.Sprintf("Found healthy replica %s at attempt %d/%d", newReplica.Address, attempt, maxRetries), "coordinator")
			return newReplica
		}

		// Se não encontrou e não é a última tentativa, aguarda antes de tentar novamente
		if attempt < maxRetries {
			time.Sleep(500 * time.Millisecond)
		}
	}

	broadcastLog("error", "Failover failed: no healthy replica available after all attempts", "coordinator")
	return nil
}

// ============================================================
// BROADCAST
// ============================================================

// broadcastMsg serializa um ProgressUpdate e o envia para todos os clientes SSE via broker.
func broadcastMsg(update ProgressUpdate) {
	data, _ := json.Marshal(update)
	broker.broadcast <- data
}

// broadcastLog envia uma mensagem de log para o terminal do servidor e para todos os clientes SSE.
// level: "info" | "warn" | "error" | "success"
func broadcastLog(level, message, source string) {
	log.Printf("[%s][%s] %s", source, level, message)
	broadcastMsg(ProgressUpdate{
		Type:    "log",
		Message: message,
		Level:   level,
	})
}

// broadcastProgress envia uma atualização de progresso do download para todos os clientes SSE.
// Calcula automaticamente o percentual a partir de received/total.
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

// formatBytes converte um número de bytes em string legível (KB, MB, GB...).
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
