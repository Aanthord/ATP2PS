package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
)

// Node represents a client node in the cluster
type Node struct {
	ID               string                 `json:"id"`
	LastSeen         time.Time              `json:"last_seen"`
	Capabilities     map[string]interface{} `json:"capabilities"`
	RunningWorkloads int                    `json:"running_workloads"`
	TotalWorkloads   int                    `json:"total_workloads"`
	Available        bool                   `json:"available"`
	Load             float64                `json:"load"` // 0.0 to 1.0
}

// Workload represents a task to be scheduled
type Workload struct {
	ID          string            `yaml:"id" json:"id"`
	Name        string            `yaml:"name" json:"name"`
	Image       string            `yaml:"image" json:"image"`
	Command     []string          `yaml:"command" json:"command"`
	Environment map[string]string `yaml:"environment" json:"environment"`
	Resources   struct {
		CPU    string `yaml:"cpu" json:"cpu"`
		Memory string `yaml:"memory" json:"memory"`
	} `yaml:"resources" json:"resources"`
	Status       string    `json:"status"`
	AssignedNode string    `json:"assigned_node"`
	SubmittedAt  time.Time `json:"submitted_at"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
	Priority     int       `yaml:"priority" json:"priority"` // Higher = more priority
}

// WorkloadQueue manages pending workloads with priority
type WorkloadQueue struct {
	workloads []*Workload
	mu        sync.RWMutex
}

// Scheduler manages the distributed workload scheduling
type Scheduler struct {
	nodes           map[string]*Node
	workloads       map[string]*Workload
	queue           *WorkloadQueue
	nodesMu         sync.RWMutex
	workloadsMu     sync.RWMutex
	aterna          *AternaServer
	schedulerID     string
	webClients      map[*websocket.Conn]bool
	webClientsMu    sync.RWMutex
	metrics         *SchedulerMetrics
}

// SchedulerMetrics tracks system performance
type SchedulerMetrics struct {
	TotalWorkloads    int64   `json:"total_workloads"`
	CompletedWorkloads int64   `json:"completed_workloads"`
	FailedWorkloads   int64   `json:"failed_workloads"`
	ActiveNodes       int     `json:"active_nodes"`
	AverageLoad       float64 `json:"average_load"`
	ThroughputPerMin  float64 `json:"throughput_per_min"`
	mu                sync.RWMutex
}

// AternaServer handles pub/sub communication
type AternaServer struct {
	endpoint    string
	schedulerID string
	// Add your aterna-specific fields here
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func main() {
	var (
		port        = flag.String("port", "9000", "Server port")
		aternaAddr  = flag.String("aterna", "localhost:9999", "Aterna pub/sub address")
		schedulerID = flag.String("scheduler-id", "", "Unique scheduler identifier")
	)
	flag.Parse()

	if *schedulerID == "" {
		*schedulerID = fmt.Sprintf("scheduler-%d", time.Now().Unix())
	}

	// Initialize components
	aterna := &AternaServer{
		endpoint:    *aternaAddr,
		schedulerID: *schedulerID,
	}

	scheduler := &Scheduler{
		nodes:       make(map[string]*Node),
		workloads:   make(map[string]*Workload),
		queue:       &WorkloadQueue{},
		aterna:      aterna,
		schedulerID: *schedulerID,
		webClients:  make(map[*websocket.Conn]bool),
		metrics:     &SchedulerMetrics{},
	}

	// Setup graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start scheduler
	go scheduler.Start(ctx)

	// Start web server
	go startWebServer(*port, scheduler)

	log.Printf("Scheduler %s started on port %s", *schedulerID, *port)
	log.Printf("Dashboard available at http://localhost:%s", *port)

	// Wait for shutdown signal
	<-sigChan
	log.Println("Shutting down scheduler...")
	cancel()
}

func (s *Scheduler) Start(ctx context.Context) {
	// Connect to aterna
	if err := s.aterna.Connect(); err != nil {
		log.Fatalf("Failed to connect to aterna: %v", err)
	}

	// Start core scheduler loops
	go s.nodeDiscoveryLoop(ctx)
	go s.schedulingLoop(ctx)
	go s.healthCheckLoop(ctx)
	go s.metricsLoop(ctx)
	go s.webSocketBroadcastLoop(ctx)

	log.Printf("Scheduler %s operational", s.schedulerID)
}

func (s *Scheduler) nodeDiscoveryLoop(ctx context.Context) {
	// Listen for node capability announcements
	for {
		select {
		case <-ctx.Done():
			return
		default:
			// Mock receiving node capabilities - replace with aterna subscription
			time.Sleep(10 * time.Second)
			
			// Simulate node registration
			nodeID := fmt.Sprintf("node-%d", time.Now().Unix()%1000)
			s.registerNode(nodeID, map[string]interface{}{
				"cpu_cores":   4,
				"memory_gb":   8,
				"available":   true,
			})
		}
	}
}

func (s *Scheduler) schedulingLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.scheduleWorkloads()
		}
	}
}

func (s *Scheduler) healthCheckLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.performHealthChecks()
		}
	}
}

func (s *Scheduler) metricsLoop(ctx context.Context) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.updateMetrics()
		}
	}
}

func (s *Scheduler) webSocketBroadcastLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.broadcastStatus()
		}
	}
}

func (s *Scheduler) registerNode(nodeID string, capabilities map[string]interface{}) {
	s.nodesMu.Lock()
	defer s.nodesMu.Unlock()

	node := &Node{
		ID:           nodeID,
		LastSeen:     time.Now(),
		Capabilities: capabilities,
		Available:    true,
		Load:         0.0,
	}

	s.nodes[nodeID] = node
	log.Printf("Registered node: %s with capabilities: %+v", nodeID, capabilities)
}

func (s *Scheduler) scheduleWorkloads() {
	s.queue.mu.Lock()
	if len(s.queue.workloads) == 0 {
		s.queue.mu.Unlock()
		return
	}

	// Sort by priority (higher first)
	sort.Slice(s.queue.workloads, func(i, j int) bool {
		return s.queue.workloads[i].Priority > s.queue.workloads[j].Priority
	})

	workload := s.queue.workloads[0]
	s.queue.workloads = s.queue.workloads[1:]
	s.queue.mu.Unlock()

	// Find best node for workload
	node := s.findBestNode(workload)
	if node == nil {
		// No available nodes, put back in queue
		s.queue.mu.Lock()
		s.queue.workloads = append([]*Workload{workload}, s.queue.workloads...)
		s.queue.mu.Unlock()
		return
	}

	// Assign workload to node
	s.assignWorkload(workload, node)
}

func (s *Scheduler) findBestNode(workload *Workload) *Node {
	s.nodesMu.RLock()
	defer s.nodesMu.RUnlock()

	var bestNode *Node
	bestScore := -1.0

	for _, node := range s.nodes {
		if !node.Available || time.Since(node.LastSeen) > 2*time.Minute {
			continue
		}

		// Simple scoring: prefer nodes with lower load
		score := 1.0 - node.Load
		if score > bestScore {
			bestScore = score
			bestNode = node
		}
	}

	return bestNode
}

func (s *Scheduler) assignWorkload(workload *Workload, node *Node) {
	workload.Status = "assigned"
	workload.AssignedNode = node.ID
	now := time.Now()
	workload.StartedAt = &now

	s.workloadsMu.Lock()
	s.workloads[workload.ID] = workload
	s.workloadsMu.Unlock()

	// Update node load
	s.nodesMu.Lock()
	node.RunningWorkloads++
	node.Load = float64(node.RunningWorkloads) / 10.0 // Assume max 10 concurrent workloads
	s.nodesMu.Unlock()

	// Send workload to node via aterna
	s.dispatchWorkload(workload, node)
	
	log.Printf("Assigned workload %s to node %s", workload.ID, node.ID)
}

func (s *Scheduler) dispatchWorkload(workload *Workload, node *Node) {
	// Send workload to specific node via aterna pub/sub
	log.Printf("Dispatching workload %s to node %s via aterna", workload.ID, node.ID)
	// Your aterna publish logic here
}

func (s *Scheduler) performHealthChecks() {
	s.nodesMu.Lock()
	defer s.nodesMu.Unlock()

	staleThreshold := 2 * time.Minute
	for nodeID, node := range s.nodes {
		if time.Since(node.LastSeen) > staleThreshold {
			log.Printf("Node %s appears stale, marking unavailable", nodeID)
			node.Available = false
		}
	}
}

func (s *Scheduler) updateMetrics() {
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()

	s.nodesMu.RLock()
	activeNodes := 0
	totalLoad := 0.0
	for _, node := range s.nodes {
		if node.Available {
			activeNodes++
			totalLoad += node.Load
		}
	}
	s.nodesMu.RUnlock()

	s.metrics.ActiveNodes = activeNodes
	if activeNodes > 0 {
		s.metrics.AverageLoad = totalLoad / float64(activeNodes)
	}

	s.workloadsMu.RLock()
	completed := int64(0)
	failed := int64(0)
	for _, w := range s.workloads {
		if w.Status == "completed" {
			completed++
		} else if w.Status == "failed" {
			failed++
		}
	}
	s.workloadsMu.RUnlock()

	s.metrics.CompletedWorkloads = completed
	s.metrics.FailedWorkloads = failed
	s.metrics.TotalWorkloads = int64(len(s.workloads))
}

func (s *Scheduler) broadcastStatus() {
	s.webClientsMu.RLock()
	defer s.webClientsMu.RUnlock()

	if len(s.webClients) == 0 {
		return
	}

	status := s.getSystemStatus()
	message, _ := json.Marshal(status)

	for conn := range s.webClients {
		if err := conn.WriteMessage(websocket.TextMessage, message); err != nil {
			delete(s.webClients, conn)
			conn.Close()
		}
	}
}

func (s *Scheduler) getSystemStatus() map[string]interface{} {
	s.nodesMu.RLock()
	nodes := make(map[string]*Node, len(s.nodes))
	for k, v := range s.nodes {
		nodes[k] = v
	}
	s.nodesMu.RUnlock()

	s.workloadsMu.RLock()
	workloads := make(map[string]*Workload, len(s.workloads))
	for k, v := range s.workloads {
		workloads[k] = v
	}
	s.workloadsMu.RUnlock()

	s.queue.mu.RLock()
	queueSize := len(s.queue.workloads)
	s.queue.mu.RUnlock()

	s.metrics.mu.RLock()
	metrics := *s.metrics
	s.metrics.mu.RUnlock()

	return map[string]interface{}{
		"nodes":      nodes,
		"workloads":  workloads,
		"queue_size": queueSize,
		"metrics":    metrics,
		"timestamp":  time.Now(),
	}
}

// Aterna server methods (mock implementation)
func (as *AternaServer) Connect() error {
	log.Printf("Scheduler connecting to aterna at %s", as.endpoint)
	// Your actual aterna connection logic here
	return nil
}

// HTTP handlers
func startWebServer(port string, scheduler *Scheduler) {
	r := mux.NewRouter()
	
	// Dashboard routes
	r.HandleFunc("/", scheduler.serveDashboard).Methods("GET")
	r.HandleFunc("/ws", scheduler.handleWebSocket).Methods("GET")
	
	// API routes
	api := r.PathPrefix("/api").Subrouter()
	api.HandleFunc("/workloads", scheduler.handleSubmitWorkload).Methods("POST")
	api.HandleFunc("/workloads", scheduler.handleGetWorkloads).Methods("GET")
	api.HandleFunc("/nodes", scheduler.handleGetNodes).Methods("GET")
	api.HandleFunc("/metrics", scheduler.handleGetMetrics).Methods("GET")
	api.HandleFunc("/status", scheduler.handleGetStatus).Methods("GET")

	log.Fatal(http.ListenAndServe(":"+port, r))
}

func (s *Scheduler) serveDashboard(w http.ResponseWriter, r *http.Request) {
	tmpl := `<!DOCTYPE html>
<html>
<head>
    <title>Distributed Scheduler Dashboard</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; background: #f5f5f5; }
        .header { background: #2c3e50; color: white; padding: 20px; border-radius: 8px; margin-bottom: 20px; }
        .metrics { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 15px; margin-bottom: 20px; }
        .metric-card { background: white; padding: 15px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .metric-value { font-size: 2em; font-weight: bold; color: #3498db; }
        .metric-label { color: #666; margin-top: 5px; }
        .section { background: white; padding: 20px; border-radius: 8px; margin-bottom: 20px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .workload-form { margin-bottom: 20px; }
        .workload-form textarea { width: 100%; height: 150px; margin: 10px 0; }
        .workload-form button { padding: 10px 20px; background: #3498db; color: white; border: none; border-radius: 4px; cursor: pointer; }
        .workload-form button:hover { background: #2980b9; }
        .workload, .node { margin: 10px 0; padding: 15px; border-left: 4px solid #ccc; background: #f9f9f9; }
        .status-pending { border-left-color: #f39c12; }
        .status-assigned { border-left-color: #3498db; }
        .status-running { border-left-color: #2ecc71; }
        .status-completed { border-left-color: #27ae60; }
        .status-failed { border-left-color: #e74c3c; }
        .node-available { border-left-color: #2ecc71; }
        .node-unavailable { border-left-color: #e74c3c; }
        .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
        @media (max-width: 768px) { .grid { grid-template-columns: 1fr; } }
    </style>
</head>
<body>
    <div class="header">
        <h1>🚀 Distributed Scheduler Dashboard</h1>
        <p>Real-time workload orchestration and node management</p>
    </div>

    <div class="metrics" id="metrics">
        <!-- Metrics will be populated by JavaScript -->
    </div>

    <div class="section">
        <h2>Submit Workload</h2>
        <div class="workload-form">
            <textarea id="yamlInput" placeholder="Enter YAML workload definition...">
id: demo-workload
name: hello-distributed-world
image: alpine:latest
command: ["sh", "-c", "echo 'Hello from' $(hostname) && sleep 5"]
environment:
  WORKER_TYPE: "compute"
resources:
  cpu: "100m"
  memory: "128Mi"
priority: 5
            </textarea>
            <button onclick="submitWorkload()">Submit Workload</button>
        </div>
    </div>

    <div class="grid">
        <div class="section">
            <h2>Active Workloads (<span id="workload-count">0</span>)</h2>
            <div id="workloads"></div>
        </div>

        <div class="section">
            <h2>Cluster Nodes (<span id="node-count">0</span>)</h2>
            <div id="nodes"></div>
        </div>
    </div>

    <script>
        const ws = new WebSocket('ws://localhost:` + port + `/ws');
        
        ws.onmessage = function(event) {
            const data = JSON.parse(event.data);
            updateDashboard(data);
        };

        function updateDashboard(data) {
            updateMetrics(data.metrics);
            updateWorkloads(data.workloads);
            updateNodes(data.nodes);
        }

        function updateMetrics(metrics) {
            const container = document.getElementById('metrics');
            container.innerHTML = '';
            
            const metricCards = [
                { label: 'Total Workloads', value: metrics.total_workloads },
                { label: 'Completed', value: metrics.completed_workloads },
                { label: 'Failed', value: metrics.failed_workloads },
                { label: 'Active Nodes', value: metrics.active_nodes },
                { label: 'Avg Load', value: (metrics.average_load * 100).toFixed(1) + '%' },
                { label: 'Throughput/min', value: metrics.throughput_per_min.toFixed(1) }
            ];

            metricCards.forEach(metric => {
                const card = document.createElement('div');
                card.className = 'metric-card';
                card.innerHTML = '<div class="metric-value">' + metric.value + '</div>' +
                               '<div class="metric-label">' + metric.label + '</div>';
                container.appendChild(card);
            });
        }

        function updateWorkloads(workloads) {
            const container = document.getElementById('workloads');
            const count = document.getElementById('workload-count');
            container.innerHTML = '';
            
            const workloadArray = Object.values(workloads);
            count.textContent = workloadArray.length;

            workloadArray.forEach(workload => {
                const div = document.createElement('div');
                div.className = 'workload status-' + workload.status;
                
                const duration = workload.started_at ? 
                    ((workload.completed_at ? new Date(workload.completed_at) : new Date()) - new Date(workload.started_at)) / 1000 : 0;
                
                div.innerHTML = '<h4>' + workload.name + ' (' + workload.id + ')</h4>' +
                               '<p><strong>Status:</strong> ' + workload.status + '</p>' +
                               '<p><strong>Node:</strong> ' + (workload.assigned_node || 'unassigned') + '</p>' +
                               '<p><strong>Command:</strong> ' + workload.command.join(' ') + '</p>' +
                               '<p><strong>Priority:</strong> ' + workload.priority + '</p>' +
                               (duration > 0 ? '<p><strong>Duration:</strong> ' + duration.toFixed(1) + 's</p>' : '');
                container.appendChild(div);
            });
        }

        function updateNodes(nodes) {
            const container = document.getElementById('nodes');
            const count = document.getElementById('node-count');
            container.innerHTML = '';
            
            const nodeArray = Object.values(nodes);
            count.textContent = nodeArray.length;

            nodeArray.forEach(node => {
                const div = document.createElement('div');
                div.className = 'node ' + (node.available ? 'node-available' : 'node-unavailable');
                
                div.innerHTML = '<h4>' + node.id + '</h4>' +
                               '<p><strong>Status:</strong> ' + (node.available ? 'Available' : 'Unavailable') + '</p>' +
                               '<p><strong>Load:</strong> ' + (node.load * 100).toFixed(1) + '%</p>' +
                               '<p><strong>Running:</strong> ' + node.running_workloads + ' workloads</p>' +
                               '<p><strong>Last Seen:</strong> ' + new Date(node.last_seen).toLocaleTimeString() + '</p>';
                container.appendChild(div);
            });
        }

        function submitWorkload() {
            const yaml = document.getElementById('yamlInput').value;
            
            fetch('/api/workloads', {
                method: 'POST',
                headers: {'Content-Type': 'text/plain'},
                body: yaml
            }).then(response => {
                if (response.ok) {
                    alert('Workload submitted successfully!');
                } else {
                    alert('Failed to submit workload');
                }
            });
        }

        // Auto-refresh if WebSocket fails
        let lastUpdate = Date.now();
        setInterval(() => {
            if (Date.now() - lastUpdate > 10000) {
                location.reload();
            }
        }, 15000);

        ws.onmessage = function(event) {
            lastUpdate = Date.now();
            const data = JSON.parse(event.data);
            updateDashboard(data);
        };
    </script>
</body>
</html>`
	
	t, _ := template.New("dashboard").Parse(tmpl)
	t.Execute(w, map[string]string{"Port": "9000"})
}

func (s *Scheduler) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		return
	}

	s.webClientsMu.Lock()
	s.webClients[conn] = true
	s.webClientsMu.Unlock()

	// Send initial status
	status := s.getSystemStatus()
	if message, err := json.Marshal(status); err == nil {
		conn.WriteMessage(websocket.TextMessage, message)
	}

	// Handle disconnect
	defer func() {
		s.webClientsMu.Lock()
		delete(s.webClients, conn)
		s.webClientsMu.Unlock()
		conn.Close()
	}()

	// Keep connection alive
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

func (s *Scheduler) handleSubmitWorkload(w http.ResponseWriter, r *http.Request) {
	var workload Workload
	if err := yaml.NewDecoder(r.Body).Decode(&workload); err != nil {
		http.Error(w, "Invalid YAML: "+err.Error(), http.StatusBadRequest)
		return
	}

	if workload.ID == "" {
		workload.ID = fmt.Sprintf("workload-%d", time.Now().Unix())
	}
	
	workload.Status = "pending"
	workload.SubmittedAt = time.Now()
	
	if workload.Priority == 0 {
		workload.Priority = 1 // Default priority
	}

	// Add to queue
	s.queue.mu.Lock()
	s.queue.workloads = append(s.queue.workloads, &workload)
	s.queue.mu.Unlock()

	log.Printf("Queued workload: %s (priority: %d)", workload.ID, workload.Priority)
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status": "queued",
		"id":     workload.ID,
	})
}

func (s *Scheduler) handleGetWorkloads(w http.ResponseWriter, r *http.Request) {
	s.workloadsMu.RLock()
	defer s.workloadsMu.RUnlock()
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.workloads)
}

func (s *Scheduler) handleGetNodes(w http.ResponseWriter, r *http.Request) {
	s.nodesMu.RLock()
	defer s.nodesMu.RUnlock()
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.nodes)
}

func (s *Scheduler) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	s.metrics.mu.RLock()
	defer s.metrics.mu.RUnlock()
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.metrics)
}

func (s *Scheduler) handleGetStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.getSystemStatus())
}
