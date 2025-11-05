# ATP2PS
# Distributed Workload Scheduler

A high-performance, zero-trust distributed workload scheduler built in Go. Orchestrates YAML-defined workloads across P2P networks with intelligent load balancing, priority scheduling, and real-time monitoring.

## 🎯 Overview

The scheduler server is the brain of your distributed compute infrastructure, providing:
- **Intelligent Workload Distribution**: Priority-based scheduling with load-aware node selection
- **Real-time Orchestration**: WebSocket-powered dashboard with live cluster monitoring
- **Zero-trust Coordination**: Secure node discovery and workload dispatch via aterna pub/sub
- **Horizontal Scalability**: Multi-scheduler coordination for enterprise-scale deployments
- **Production Monitoring**: Comprehensive metrics, health checks, and performance analytics

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Aterna Pub/Sub Backbone                 │
│                   (Scaling & Discovery)                    │
└─────────────┬───────────────────┬───────────────────────────┘
              │                   │
    ┌─────────▼─────────┐        │        ┌─────────────────┐
    │   Scheduler A     │        │        │   Scheduler B   │
    │   (Primary)       │        │        │   (Replica)     │
    │                   │        │        │                 │
    │ ┌─────────────────┐│        │        │┌─────────────────┐│
    │ │ Work Queue      ││        │        ││ Work Queue      ││
    │ │ • Priority Sort ││        │        ││ • Sync'd State  ││
    │ │ • Load Balance  ││        │        ││ • Failover      ││
    │ └─────────────────┘│        │        │└─────────────────┘│
    │                   │        │        │                 │
    │ ┌─────────────────┐│        │        │┌─────────────────┐│
    │ │ Node Manager    ││        │        ││ Node Manager    ││
    │ │ • Discovery     ││        │        ││ • Health Check  ││
    │ │ • Health Check  ││        │        ││ • Capabilities  ││
    │ └─────────────────┘│        │        │└─────────────────┘│
    └───────────────────┘        │        └─────────────────┘
                                 │
                   ┌─────────────▼─────────────┐
                   │      Client Nodes         │
                   │                          │
                   │ ┌──────┐ ┌──────┐ ┌──────┐│
                   │ │Node 1│ │Node 2│ │Node N││
                   │ │      │ │      │ │      ││
                   │ └──────┘ └──────┘ └──────┘│
                   └──────────────────────────┘
```

## 🚀 Core Features

### Intelligent Scheduling Engine
- **Priority-based Queue**: Higher priority workloads execute first
- **Load-aware Placement**: Distributes workloads based on node capacity
- **Resource Matching**: Matches workload requirements to node capabilities
- **Anti-affinity Rules**: Spreads workloads for fault tolerance
- **Deadline Scheduling**: SLA-aware workload execution

### Real-time Monitoring Dashboard
- **Live Cluster View**: Real-time node status and workload distribution
- **Performance Metrics**: Throughput, completion rates, and resource utilization
- **Interactive Workload Submission**: YAML editor with validation
- **Historical Analytics**: Trend analysis and capacity planning
- **Alert Management**: Configurable alerts for failures and bottlenecks

### Zero-trust Security
- **Node Authentication**: Cryptographic node identity verification
- **Workload Signing**: Digital signatures for workload integrity
- **Capability-based Access**: Fine-grained permission controls
- **Audit Logging**: Complete audit trail for compliance
- **Network Encryption**: End-to-end encryption via aterna

## 🛠️ Installation & Setup

### Prerequisites
- Go 1.21 or later
- Access to aterna pub/sub infrastructure
- PostgreSQL/Redis (optional, for persistence)
- Prometheus (optional, for metrics)

### Quick Start

1. **Install and build:**
```bash
git clone <repository>
cd distributed-scheduler
go mod tidy
go build -o scheduler server-main.go
```

2. **Run single scheduler:**
```bash
./scheduler -port=9000 -scheduler-id=main-scheduler
```

3. **Access dashboard:**
```
http://localhost:9000
```

### Production Deployment

**High Availability Setup:**
```bash
# Primary scheduler
./scheduler -port=9000 -scheduler-id=scheduler-primary \
  -aterna=prod-cluster:9999 -mode=primary

# Replica schedulers
./scheduler -port=9001 -scheduler-id=scheduler-replica-1 \
  -aterna=prod-cluster:9999 -mode=replica

./scheduler -port=9002 -scheduler-id=scheduler-replica-2 \
  -aterna=prod-cluster:9999 -mode=replica
```

**Load Balancer Configuration:**
```nginx
upstream schedulers {
    server scheduler-1:9000;
    server scheduler-2:9001;
    server scheduler-3:9002;
}

server {
    listen 80;
    location / {
        proxy_pass http://schedulers;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
    }
}
```

## ⚙️ Configuration

### Command Line Options

```bash
Usage: ./scheduler [options]

Core Options:
  -port string              Server port (default: "9000")
  -scheduler-id string      Unique scheduler identifier (auto-generated)
  -aterna string           Aterna pub/sub address (default: "localhost:9999")

Advanced Options:
  -mode string             Scheduler mode: primary|replica (default: "primary")
  -max-queue-size int      Maximum workload queue size (default: 10000)
  -scheduling-interval duration  Scheduling loop interval (default: 2s)
  -health-check-interval duration  Node health check interval (default: 30s)
  -metrics-interval duration      Metrics collection interval (default: 60s)

Persistence Options:
  -db-url string           Database connection string (optional)
  -redis-url string        Redis connection string (optional)

Security Options:
  -tls-cert string         TLS certificate file
  -tls-key string          TLS private key file
  -auth-token string       API authentication token
```

### Environment Variables

```bash
# Core Configuration
export SCHEDULER_PORT="9000"
export SCHEDULER_ID="prod-scheduler-$(hostname)"
export ATERNA_ENDPOINT="prod-cluster.company.com:9999"

# Scaling Configuration
export MAX_CONCURRENT_WORKLOADS="1000"
export SCHEDULING_INTERVAL="1s"
export NODE_DISCOVERY_TIMEOUT="5m"

# Security Configuration
export TLS_CERT_FILE="/etc/certs/scheduler.crt"
export TLS_KEY_FILE="/etc/certs/scheduler.key"
export API_AUTH_TOKEN="your-secure-token"

# Observability
export PROMETHEUS_ENDPOINT="prometheus:9090"
export LOG_LEVEL="info"
export METRICS_ENABLED="true"
```

### Configuration File

Create `scheduler.yaml`:

```yaml
scheduler:
  id: "production-scheduler"
  port: 9000
  mode: "primary"
  
aterna:
  endpoint: "aterna-cluster:9999"
  topics:
    workload_queue: "workloads.queue"
    node_discovery: "nodes.discovery"
    health_reports: "nodes.health"
    
scheduling:
  algorithm: "load_aware_priority"
  max_queue_size: 10000
  interval: "2s"
  node_selection_strategy: "least_loaded"
  
monitoring:
  health_check_interval: "30s"
  metrics_interval: "60s"
  dashboard_refresh: "2s"
  
security:
  tls:
    enabled: true
    cert_file: "/etc/certs/scheduler.crt"
    key_file: "/etc/certs/scheduler.key"
  authentication:
    enabled: true
    token_file: "/etc/secrets/api-token"
    
persistence:
  enabled: true
  database:
    url: "postgres://user:pass@db:5432/scheduler"
  redis:
    url: "redis://cache:6379/0"
```

Load configuration:
```bash
./scheduler -config=scheduler.yaml
```

## 🌐 Dashboard & Monitoring

### Web Dashboard Features

The scheduler provides a comprehensive web interface at `http://localhost:9000`:

**📊 Real-time Metrics Grid:**
- Total/Completed/Failed workload counts
- Active node count and average cluster load
- Throughput metrics (workloads per minute)
- Queue depth and processing latency

**🎛️ Workload Management:**
- Interactive YAML editor with syntax validation
- Drag-and-drop workload file upload
- Bulk workload submission and templating
- Workload dependency visualization

**🖥️ Cluster Overview:**
- Live node status with health indicators
- Resource utilization heatmaps
- Geographic node distribution (if enabled)
- Node capability matrix

**📈 Performance Analytics:**
- Historical performance trends
- Resource utilization over time
- SLA compliance tracking
- Capacity planning insights

### WebSocket API

Real-time updates via WebSocket at `ws://localhost:9000/ws`:

```javascript
const ws = new WebSocket('ws://localhost:9000/ws');

ws.onmessage = function(event) {
    const data = JSON.parse(event.data);
    
    // data.nodes - Current node status
    // data.workloads - Active workload list
    // data.metrics - Performance metrics
    // data.queue_size - Pending workload count
    // data.timestamp - Update timestamp
};
```

## 🔌 REST API

### Workload Management

**Submit Workload:**
```http
POST /api/workloads
Content-Type: text/plain
Authorization: Bearer <token>

id: high-priority-task
name: urgent-analytics
image: analytics:latest
command: ["python", "urgent_analysis.py"]
priority: 10
resources:
  cpu: "2000m"
  memory: "4Gi"
```

**List Workloads:**
```http
GET /api/workloads?status=running&limit=50&offset=0
```

**Get Workload Details:**
```http
GET /api/workloads/{workload-id}
```

**Cancel Workload:**
```http
DELETE /api/workloads/{workload-id}
```

### Cluster Management

**List Nodes:**
```http
GET /api/nodes?available=true
```

**Get Node Details:**
```http
GET /api/nodes/{node-id}
```

**Drain Node:**
```http
POST /api/nodes/{node-id}/drain
```

### System Monitoring

**Get Metrics:**
```http
GET /api/metrics
```

**Get System Status:**
```http
GET /api/status
```

**Health Check:**
```http
GET /api/health
```

### Response Examples

**Workload Status Response:**
```json
{
  "id": "analytics-task-001",
  "name": "customer-segmentation",
  "status": "running",
  "assigned_node": "worker-gpu-01",
  "submitted_at": "2025-11-05T10:30:00Z",
  "started_at": "2025-11-05T10:30:15Z",
  "estimated_completion": "2025-11-05T10:45:00Z",
  "priority": 8,
  "resources": {
    "cpu_allocated": "2000m",
    "memory_allocated": "4Gi",
    "gpu_allocated": "1"
  },
  "progress": {
    "percent": 65,
    "stage": "model_training",
    "eta_seconds": 450
  }
}
```

**Cluster Metrics Response:**
```json
{
  "cluster": {
    "total_nodes": 25,
    "active_nodes": 23,
    "total_workloads": 1247,
    "running_workloads": 45,
    "queued_workloads": 8,
    "completed_workloads": 1194,
    "failed_workloads": 8
  },
  "performance": {
    "throughput_per_minute": 12.5,
    "average_execution_time": 180.5,
    "queue_wait_time": 15.2,
    "success_rate": 99.2
  },
  "resources": {
    "total_cpu_cores": 400,
    "allocated_cpu_cores": 245,
    "total_memory_gb": 3200,
    "allocated_memory_gb": 1850,
    "cpu_utilization": 61.25,
    "memory_utilization": 57.8
  }
}
```

## 🔗 Aterna Integration

### Integration Architecture

The scheduler integrates deeply with aterna for distributed coordination:

```go
// Primary integration points
type AternaServer struct {
    endpoint    string
    schedulerID string
    client      *AternaClient
    
    // Topic subscriptions
    nodeDiscovery   chan NodeAnnouncement
    healthReports   chan HealthReport
    workloadStatus  chan WorkloadUpdate
    
    // Topic publishers
    workloadDispatch Publisher
    systemStatus     Publisher
}
```

### Message Flow

**📨 Inbound Messages (Subscribe):**

```yaml
# Node Discovery - nodes.announce
topic: "nodes.announce"
message:
  node_id: "worker-gpu-001"
  capabilities:
    cpu_cores: 16
    memory_gb: 64
    gpu_count: 2
    gpu_type: "A100"
  availability: true
  location: "us-west-2a"

# Health Reports - nodes.health.{node-id}
topic: "nodes.health.worker-001"
message:
  node_id: "worker-001"
  timestamp: "2025-11-05T10:30:00Z"
  cpu_usage: 65.2
  memory_usage: 78.5
  running_workloads: 3
  status: "healthy"

# Workload Status - workloads.status.{workload-id}
topic: "workloads.status.task-001"
message:
  workload_id: "task-001"
  node_id: "worker-002"
  status: "completed"
  exit_code: 0
  execution_time: 125.5
  output_size: 2048
```

**📤 Outbound Messages (Publish):**

```yaml
# Workload Dispatch - workloads.dispatch.{node-id}
topic: "workloads.dispatch.worker-001"
message:
  workload:
    id: "analytics-task-001"
    name: "customer-analysis"
    image: "analytics:v2.1"
    command: ["python", "analyze.py"]
    environment:
      DATA_SOURCE: "s3://customer-data/"
    resources:
      cpu: "1000m"
      memory: "2Gi"
  scheduler_id: "scheduler-primary"
  dispatch_time: "2025-11-05T10:30:00Z"
  deadline: "2025-11-05T11:00:00Z"

# Scheduler Status - schedulers.status.{scheduler-id}
topic: "schedulers.status.scheduler-primary"
message:
  scheduler_id: "scheduler-primary"
  mode: "primary"
  active_nodes: 25
  queued_workloads: 8
  processing_rate: 12.5
  last_heartbeat: "2025-11-05T10:30:00Z"
```

### Implementation Guide

**1. Connection Setup:**
```go
func (as *AternaServer) Connect() error {
    client, err := aterna.NewClient(aterna.Config{
        Endpoint: as.endpoint,
        Identity: as.schedulerID,
        TLS: aterna.TLSConfig{
            CertFile: "/etc/certs/scheduler.crt",
            KeyFile:  "/etc/certs/scheduler.key",
        },
    })
    if err != nil {
        return fmt.Errorf("failed to connect to aterna: %w", err)
    }
    
    as.client = client
    return nil
}
```

**2. Topic Subscriptions:**
```go
func (s *Scheduler) subscribeToTopics() error {
    // Node discovery
    nodesSub, err := s.aterna.client.Subscribe("nodes.announce")
    if err != nil {
        return err
    }
    go s.handleNodeAnnouncements(nodesSub)
    
    // Health reports
    healthSub, err := s.aterna.client.Subscribe("nodes.health.*")
    if err != nil {
        return err
    }
    go s.handleHealthReports(healthSub)
    
    // Workload status updates
    statusSub, err := s.aterna.client.Subscribe("workloads.status.*")
    if err != nil {
        return err
    }
    go s.handleWorkloadStatus(statusSub)
    
    return nil
}
```

**3. Workload Dispatch:**
```go
func (s *Scheduler) dispatchWorkload(workload *Workload, node *Node) error {
    message := WorkloadDispatchMessage{
        Workload:      workload,
        SchedulerID:   s.schedulerID,
        DispatchTime:  time.Now(),
        Deadline:      time.Now().Add(workload.Timeout),
    }
    
    topic := fmt.Sprintf("workloads.dispatch.%s", node.ID)
    return s.aterna.client.Publish(topic, message)
}
```

## 🧠 Scheduling Algorithms

### Priority-based Scheduling

The default algorithm considers multiple factors:

```go
type SchedulingScore struct {
    Priority      float64  // Workload priority (0-10)
    LoadFactor    float64  // Node load (0.0-1.0, lower is better)
    ResourceMatch float64  // Resource compatibility (0.0-1.0)
    Affinity      float64  // Workload affinity rules
    Latency       float64  // Network latency to node
}

func calculateScore(workload *Workload, node *Node) float64 {
    score := SchedulingScore{
        Priority:      float64(workload.Priority) / 10.0,
        LoadFactor:    1.0 - node.Load,
        ResourceMatch: calculateResourceMatch(workload, node),
        Affinity:      calculateAffinity(workload, node),
        Latency:       1.0 - (node.Latency / maxLatency),
    }
    
    // Weighted scoring
    return (score.Priority * 0.4) +
           (score.LoadFactor * 0.3) +
           (score.ResourceMatch * 0.2) +
           (score.Affinity * 0.05) +
           (score.Latency * 0.05)
}
```

### Advanced Scheduling Strategies

**Round Robin:**
```go
func (s *Scheduler) scheduleRoundRobin(workload *Workload) *Node {
    availableNodes := s.getAvailableNodes()
    if len(availableNodes) == 0 {
        return nil
    }
    
    s.rrIndex = (s.rrIndex + 1) % len(availableNodes)
    return availableNodes[s.rrIndex]
}
```

**Bin Packing:**
```go
func (s *Scheduler) scheduleBinPacking(workload *Workload) *Node {
    bestNode := (*Node)(nil)
    bestFit := math.MaxFloat64
    
    for _, node := range s.getAvailableNodes() {
        if !s.canFitWorkload(node, workload) {
            continue
        }
        
        // Calculate remaining capacity after placing workload
        remainingCPU := node.AvailableCPU - workload.RequiredCPU
        remainingMem := node.AvailableMemory - workload.RequiredMemory
        waste := remainingCPU + remainingMem
        
        if waste < bestFit {
            bestFit = waste
            bestNode = node
        }
    }
    
    return bestNode
}
```

## 🚀 High Availability & Scaling

### Multi-Scheduler Coordination

**Leader Election via Aterna:**
```go
func (s *Scheduler) participateInLeaderElection() {
    election := s.aterna.client.NewElection("scheduler-leader", s.schedulerID)
    
    election.OnBecomeLeader(func() {
        log.Printf("Scheduler %s became leader", s.schedulerID)
        s.mode = "primary"
        s.startSchedulingLoop()
    })
    
    election.OnLoseLeadership(func() {
        log.Printf("Scheduler %s lost leadership", s.schedulerID)
        s.mode = "replica"
        s.stopSchedulingLoop()
    })
    
    election.Start()
}
```

**State Synchronization:**
```go
func (s *Scheduler) syncState() {
    // Publish current state for replicas
    state := SchedulerState{
        Nodes:     s.nodes,
        Workloads: s.workloads,
        Queue:     s.queue.workloads,
        Metrics:   s.metrics,
    }
    
    s.aterna.client.Publish("scheduler.state", state)
}
```

### Horizontal Scaling

**Auto-scaling Configuration:**
```yaml
scaling:
  enabled: true
  min_schedulers: 2
  max_schedulers: 10
  
  triggers:
    queue_depth:
      threshold: 100
      scale_up_cooldown: "5m"
    
    cpu_usage:
      threshold: 80
      scale_up_cooldown: "3m"
    
    response_time:
      threshold: "5s"
      scale_up_cooldown: "2m"
```

**Deployment Scaling:**
```bash
# Kubernetes Horizontal Pod Autoscaler
kubectl apply -f - <<EOF
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: scheduler-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: distributed-scheduler
  minReplicas: 3
  maxReplicas: 20
  metrics:
  - type: Pods
    pods:
      metric:
        name: queue_depth
      target:
        type: AverageValue
        averageValue: "50"
EOF
```

## 🔒 Security & Authentication

### TLS Configuration

**Generate Certificates:**
```bash
# Generate CA
openssl genrsa -out ca.key 4096
openssl req -new -x509 -key ca.key -sha256 -subj "/C=US/ST=CA/O=Company/CN=CA" -days 3650 -out ca.crt

# Generate scheduler certificate
openssl genrsa -out scheduler.key 4096
openssl req -new -key scheduler.key -out scheduler.csr -subj "/C=US/ST=CA/O=Company/CN=scheduler"
openssl x509 -req -in scheduler.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out scheduler.crt -days 365 -sha256
```

**Enable TLS:**
```bash
./scheduler -tls-cert=scheduler.crt -tls-key=scheduler.key -port=9443
```

### API Authentication

**Token-based Authentication:**
```bash
# Generate API token
export API_TOKEN=$(openssl rand -hex 32)

# Start scheduler with auth
./scheduler -auth-token=$API_TOKEN

# Make authenticated requests
curl -H "Authorization: Bearer $API_TOKEN" \
  http://localhost:9000/api/workloads
```

**JWT Authentication:**
```go
type JWTClaims struct {
    UserID      string   `json:"user_id"`
    Roles       []string `json:"roles"`
    Permissions []string `json:"permissions"`
    jwt.StandardClaims
}

func (s *Scheduler) validateJWT(tokenString string) (*JWTClaims, error) {
    token, err := jwt.ParseWithClaims(tokenString, &JWTClaims{}, func(token *jwt.Token) (interface{}, error) {
        return s.jwtSecret, nil
    })
    
    if claims, ok := token.Claims.(*JWTClaims); ok && token.Valid {
        return claims, nil
    }
    
    return nil, err
}
```

## 📊 Observability & Monitoring

### Prometheus Metrics

The scheduler exposes comprehensive metrics at `/metrics`:

```go
var (
    workloadsTotal = prometheus.NewCounterVec(
        prometheus.CounterOpts{
            Name: "scheduler_workloads_total",
            Help: "Total number of workloads processed",
        },
        []string{"status", "priority"},
    )
    
    schedulingDuration = prometheus.NewHistogramVec(
        prometheus.HistogramOpts{
            Name: "scheduler_scheduling_duration_seconds",
            Help: "Time spent scheduling workloads",
            Buckets: prometheus.DefBuckets,
        },
        []string{"algorithm"},
    )
    
    nodesActive = prometheus.NewGauge(
        prometheus.GaugeOpts{
            Name: "scheduler_nodes_active",
            Help: "Number of active nodes",
        },
    )
)
```

### Grafana Dashboard

Import the provided Grafana dashboard (`grafana-dashboard.json`):

**Key Panels:**
- Workload throughput and success rates
- Node availability and resource utilization
- Queue depth and wait times
- Scheduler performance metrics
- Error rates and alert triggers

### Logging Configuration

**Structured Logging:**
```go
import "github.com/sirupsen/logrus"

func setupLogging() {
    logrus.SetFormatter(&logrus.JSONFormatter{})
    logrus.SetLevel(logrus.InfoLevel)
    
    // Add common fields
    logrus.WithFields(logrus.Fields{
        "component":    "scheduler",
        "version":      version,
        "scheduler_id": schedulerID,
    })
}
```

**Log Aggregation:**
```yaml
# Vector configuration for log shipping
sources:
  scheduler_logs:
    type: file
    include:
      - /var/log/scheduler/*.log
    
transforms:
  parse_json:
    type: json_parser
    inputs: ["scheduler_logs"]
    
sinks:
  elasticsearch:
    type: elasticsearch
    inputs: ["parse_json"]
    endpoint: "https://elasticsearch:9200"
```

## 🚨 Troubleshooting

### Common Issues

**High Queue Depth:**
```bash
# Check scheduler status
curl -s http://localhost:9000/api/status | jq '.queue_size'

# Check node availability
curl -s http://localhost:9000/api/nodes | jq '[.[] | select(.available == true)] | length'

# Scale up nodes if needed
kubectl scale deployment worker-nodes --replicas=20
```

**Scheduler Performance:**
```bash
# Check scheduling latency
curl -s http://localhost:9000/metrics | grep scheduling_duration

# Monitor CPU/memory usage
top -p $(pgrep scheduler)

# Check aterna connection
curl -s http://localhost:9000/api/health | jq '.aterna_status'
```

**Node Communication Issues:**
```bash
# Test aterna connectivity
go run debug/aterna-test.go -endpoint=aterna:9999

# Check firewall rules
sudo iptables -L | grep 9999

# Verify certificates
openssl s_client -connect aterna:9999 -cert scheduler.crt -key scheduler.key
```

### Debug Mode

Enable verbose debugging:

```bash
./scheduler -log-level=debug -enable-profiling=true
```

**Performance Profiling:**
```bash
# CPU profiling
go tool pprof http://localhost:9000/debug/pprof/profile

# Memory profiling
go tool pprof http://localhost:9000/debug/pprof/heap

# Goroutine analysis
go tool pprof http://localhost:9000/debug/pprof/goroutine
```

### Health Checks

**Kubernetes Health Probes:**
```yaml
livenessProbe:
  httpGet:
    path: /api/health
    port: 9000
  initialDelaySeconds: 30
  periodSeconds: 10

readinessProbe:
  httpGet:
    path: /api/ready
    port: 9000
  initialDelaySeconds: 5
  periodSeconds: 5
```

## 🐳 Production Deployment

### Docker Container

**Dockerfile:**
```dockerfile
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o scheduler server-main.go

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/scheduler .
COPY --from=builder /app/config/ ./config/
EXPOSE 9000
CMD ["./scheduler", "-config=config/production.yaml"]
```

**Build and Run:**
```bash
# Build image
docker build -t distributed-scheduler:latest .

# Run container
docker run -d \
  --name scheduler \
  -p 9000:9000 \
  -v /etc/certs:/etc/certs:ro \
  -v /etc/config:/etc/config:ro \
  -e SCHEDULER_ID=$(hostname) \
  distributed-scheduler:latest
```

### Kubernetes Deployment

**deployment.yaml:**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: distributed-scheduler
  labels:
    app: scheduler
spec:
  replicas: 3
  selector:
    matchLabels:
      app: scheduler
  template:
    metadata:
      labels:
        app: scheduler
    spec:
      containers:
      - name: scheduler
        image: distributed-scheduler:latest
        ports:
        - containerPort: 9000
        env:
        - name: SCHEDULER_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: ATERNA_ENDPOINT
          value: "aterna-service:9999"
        volumeMounts:
        - name: config
          mountPath: /etc/config
        - name: certs
          mountPath: /etc/certs
        resources:
          requests:
            cpu: 100m
            memory: 128Mi
          limits:
            cpu: 500m
            memory: 512Mi
        livenessProbe:
          httpGet:
            path: /api/health
            port: 9000
          initialDelaySeconds: 30
        readinessProbe:
          httpGet:
            path: /api/ready
            port: 9000
          initialDelaySeconds: 5
      volumes:
      - name: config
        configMap:
          name: scheduler-config
      - name: certs
        secret:
          secretName: scheduler-certs
```

**Service and Ingress:**
```yaml
---
apiVersion: v1
kind: Service
metadata:
  name: scheduler-service
spec:
  selector:
    app: scheduler
  ports:
  - port: 80
    targetPort: 9000
  type: LoadBalancer

---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: scheduler-ingress
  annotations:
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
    nginx.ingress.kubernetes.io/websocket-services: "scheduler-service"
spec:
  tls:
  - hosts:
    - scheduler.company.com
    secretName: scheduler-tls
  rules:
  - host: scheduler.company.com
    http:
      paths:
      - path: /
        pathType: Prefix
        backend:
          service:
            name: scheduler-service
            port:
              number: 80
```

### Helm Chart

**values.yaml:**
```yaml
replicaCount: 3

image:
  repository: distributed-scheduler
  tag: latest
  pullPolicy: IfNotPresent

config:
  scheduler:
    mode: primary
    max_queue_size: 10000
  aterna:
    endpoint: "aterna-cluster:9999"
  
ingress:
  enabled: true
  hostname: scheduler.company.com
  
monitoring:
  prometheus:
    enabled: true
  grafana:
    enabled: true
    
autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 20
  targetCPUUtilizationPercentage: 70
```

## 🔮 Advanced Features

### Multi-region Deployment

**Global Scheduler Federation:**
```yaml
regions:
  us-west:
    schedulers: 3
    aterna_endpoint: "aterna-usw.company.com:9999"
    
  eu-west:
    schedulers: 2
    aterna_endpoint: "aterna-euw.company.com:9999"
    
  asia-pacific:
    schedulers: 2
    aterna_endpoint: "aterna-apac.company.com:9999"

federation:
  cross_region_scheduling: true
  latency_threshold: "100ms"
  data_locality_weight: 0.8
```

### Custom Scheduling Plugins

**Plugin Interface:**
```go
type SchedulingPlugin interface {
    Name() string
    Score(workload *Workload, node *Node) (float64, error)
    Filter(workload *Workload, nodes []*Node) ([]*Node, error)
}

// GPU-aware scheduling plugin
type GPUSchedulingPlugin struct{}

func (p *GPUSchedulingPlugin) Score(workload *Workload, node *Node) (float64, error) {
    if workload.RequiresGPU() {
        if node.HasGPU() {
            return 1.0 - node.GPUUtilization(), nil
        }
        return 0.0, nil
    }
    return 0.5, nil
}
```

### Workload Dependencies

**DAG Scheduling:**
```yaml
id: ml-pipeline
name: machine-learning-pipeline
dependencies:
  - id: data-preprocessing
    name: preprocess-dataset
    image: preprocessing:latest
    command: ["python", "preprocess.py"]
    
  - id: model-training
    name: train-model
    image: training:latest
    command: ["python", "train.py"]
    depends_on: ["data-preprocessing"]
    
  - id: model-evaluation
    name: evaluate-model
    image: evaluation:latest
    command: ["python", "evaluate.py"]
    depends_on: ["model-training"]
```

## 📚 Reference

### API Reference

Complete API documentation is available at `/docs` when the scheduler is running.

### Configuration Reference

All configuration options with defaults and validation rules are documented in `config/schema.yaml`.

### Metrics Reference

Comprehensive list of Prometheus metrics is available in `docs/metrics.md`.

## 🤝 Contributing

1. Fork the repository
2. Create feature branch: `git checkout -b feature/amazing-scheduler-feature`
3. Run tests: `go test ./...`
4. Run linting: `golangci-lint run`
5. Commit changes: `git commit -m 'Add amazing scheduler feature'`
6. Push to branch: `git push origin feature/amazing-scheduler-feature`
7. Open Pull Request

### Development Setup

```bash
# Install development dependencies
make dev-setup

# Run tests
make test

# Run integration tests
make test-integration

# Start development environment
make dev-up
```

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Support


- **Issues**: Report bugs via GitHub Issues


---

**Built for enterprise-scale distributed computing. Schedule workloads intelligently, anywhere, anytime. 🚀**
