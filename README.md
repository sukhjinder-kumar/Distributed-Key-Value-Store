# 🚀 High-Availability Distributed Key-Value Store (Raft & gRPC)

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?style=for-the-badge&logo=go)](https://golang.org/)
[![gRPC](https://img.shields.io/badge/gRPC-v1.62-4285F4?style=for-the-badge&logo=google)](https://grpc.io/)
[![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED?style=for-the-badge&logo=docker)](https://www.docker.com/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Orchestrated-326CE5?style=for-the-badge&logo=kubernetes)](https://kubernetes.io/)

A production-grade, highly available, and fault-tolerant distributed key-value store engineered in Go from scratch. The system utilizes a custom implementation of the **Raft Consensus Algorithm** for state replication and **gRPC** for low-latency peer-to-peer and client-to-node communication. The entire system is fully containerized and orchestrated for high availability on Kubernetes.

---

## 🏛️ System Architecture

This project implements a fully decentralized architecture where nodes form a consensus cluster. A client can make read/write queries to **any** node. Follower nodes automatically redirect write/delete requests to the elected Leader.

```mermaid
flowchart TB
    subgraph Client Space
        Client[Interactive CLI Client]
    end

    subgraph Raft Consensus Cluster
        direction TB
        subgraph node0 [Pod: raft-0 / node-0]
            Raft0[Raft Engine] <--> State0[(InMemory KV Store)]
            Storage0[(Stable Storage: state.json)] <--> Raft0
        end

        subgraph node1 [Pod: raft-1 / node-1]
            Raft1[Raft Engine] <--> State1[(InMemory KV Store)]
            Storage1[(Stable Storage: state.json)] <--> Raft1
        end

        subgraph node2 [Pod: raft-2 / node-2]
            Raft2[Raft Engine] <--> State2[(InMemory KV Store)]
            Storage2[(Stable Storage: state.json)] <--> Raft2
        end
    end

    %% Network Connections
    Client -- 1. Query (Set/Get/Del) --> node1
    node1 -- "2. Redirection Hint (Leader address)" --> Client
    Client -- 3. Retry Query --> node0
    
    node0 -- "4. AppendEntries RPCs (gRPC)" --> node1
    node0 -- "4. AppendEntries RPCs (gRPC)" --> node2
    
    classDef leader fill:#2e7d32,stroke:#1b5e20,stroke-width:2px,color:#fff;
    classDef follower fill:#1565c0,stroke:#0d47a1,stroke-width:1px,color:#fff;
    class node0 leader;
    class node1,node2 follower;
```

### Key Engineering Features

1. **Custom Raft Consensus Engine**: Strictly adheres to the Raft paper invariants:
   - **Leader Election**: Randomized election timers (150ms–300ms) prevent split votes, and candidate log up-to-date checks ensure safety.
   - **Log Replication**: Linear log indexing with heartbeat synchronization (every 50ms) to align followers' logs.
   - **Commit Safety**: Entries are committed only when replicated on a majority of active cluster nodes.
2. **Robust File-Based Persistence**: Saves cluster state (`currentTerm`, `votedFor`, and `log` array) atomically via a write-and-rename pattern to prevent corruption. Replays committed logs on boot to rebuild the in-memory state.
3. **Transparent Client Redirection**: Follower nodes return gRPC redirection metadata containing the leader's current IP address, letting clients dynamically reconnect and retry seamlessly.
4. **Kubernetes Native Orchestration**: Utilizes a `StatefulSet` with headless network DNS names and Persistent Volume mounts to ensure stable pod identifiers (`raft-0`, `raft-1`, `raft-2`) necessary for node addressing.

---

## 📁 Repository Layout

```bash
Distributed Key Value Store/
├── proto/
│   └── raft.proto          # Protobuf definitions for Raft RPCs and KV services
├── pb/
│   # Automatically compiled protobuf files generated at build-time
├── raft/
│   ├── node.go             # Node lifecycle, election loops, tickers, and state getters
│   ├── consensus.go        # RequestVote, AppendEntries RPC handlers & log replication logic
│   ├── log.go              # Storage struct, atomic file writer, and persistent models
│   └── state_machine.go    # Thread-safe in-memory key-value state machine
├── server/
│   └── server.go           # gRPC Server implementation binding Raft and KV services
├── client/
│   └── client.go           # High-performance client CLI with leader tracking and retries
├── k8s/
│   ├── statefulset.yaml    # Kubernetes StatefulSet configuring storage and boot-logic
│   └── service.yaml        # Headless internal peer service and external NodePort service
├── main.go                 # Node initialization, CLI flags, and graceful shutdown signal handler
├── go.mod                  # Go module dependency configuration
├── Dockerfile              # Multi-stage image build (compiles protos and Go binaries)
└── docker-compose.yml      # Local multi-container orchestration configuration
```

---

## 💻 Command Line Interfaces (CLI Guide)

This section documents the configuration parameters and execution syntax for both the consensus servers and client interfaces.

### 1. The Server Binary (`./server/main`)
The server runs the Raft engine, boots a gRPC server, and processes client reads/writes.

| Flag | Type | Required | Default | Description |
|---|---|---|---|---|
| `--id` | `string` | **Yes** | `""` | A unique identifier for this Raft cluster node (e.g., `node-0`). |
| `--port` | `int` | No | `50051` | The gRPC network port this node listens on for peer consensus & client requests. |
| `--storage-path` | `string` | **Yes** | `""` | Local file path for state storage (saves `currentTerm`, `votedFor`, and committed `log` array). |
| `--peers` | `string` | No | `""` | Comma-separated list of peer ID=address mappings (e.g., `node-0=localhost:50051,node-1=localhost:50052`). |

### 2. The Client Binary (`./client/client`)
An interactive CLI utility to execute operations against the cluster. It automatically tracks the active leader and follows follower redirection metadata.

```bash
# General Syntax
./client/client --addr=<initial-node-address> <operation> <key> [value]
```

- `--addr`: The gRPC address of any node in the cluster (follower or leader). Defaults to `localhost:50051`.
- `<operation>`: Can be `set`, `get`, or `delete`.

#### Operations Reference:
- **Set a key-value**: `./client/client --addr=localhost:50052 set database redis`
- **Get a key value**: `./client/client --addr=localhost:50053 get database`
- **Delete a key**: `./client/client --addr=localhost:50051 delete database`

---

## 🚀 Running a Local Process Cluster (No Docker)
You can run the entire 3-node cluster directly as loopback processes on your host system.

### 1. Compile Protobuf & Binaries
Compile the gRPC transport and build local binaries:
```bash
# Generate protobuf structures
mkdir -p pb
protoc --go_out=. --go-grpc_out=. proto/raft.proto

# Clean dependencies and compile
go mod tidy
go build -o server main.go
go build -o client client/client.go

# Make executable
chmod +x server/main client/client
```

### 2. Start the Cluster Nodes
Launch each node in its own terminal tab/session:
```bash
# Terminal Tab 1: Start Node 0
./server/main --id=node-0 --port=50051 --peers=node-0=localhost:50051,node-1=localhost:50052,node-2=localhost:50053 --storage-path=node-0-state.json

# Terminal Tab 2: Start Node 1
./server/main --id=node-1 --port=50052 --peers=node-0=localhost:50051,node-1=localhost:50052,node-2=localhost:50053 --storage-path=node-1-state.json

# Terminal Tab 3: Start Node 2
./server/main --id=node-2 --port=50053 --peers=node-0=localhost:50051,node-1=localhost:50052,node-2=localhost:50053 --storage-path=node-2-state.json
```

### 3. Interact Using the Client CLI
Open a fourth terminal and run your operations:
```bash
# 1. Write to Node 1 (Follower) -> Automatically redirects to the active leader!
./client/client --addr=localhost:50052 set mykey "myvalue"

# 2. Read from Node 2 (Follower) -> Redirects to leader for linearizable read
./client/client --addr=localhost:50053 get mykey
```

---

## 🛠️ Running Locally (Docker Compose)

The easiest way to boot the cluster is using Docker Compose. This spins up three nodes on ports `50051`, `50052`, and `50053`.

### 1. Start the Cluster
Compile the project and boot the containerized nodes:
```bash
docker-compose up --build
```
*Observe the terminal logs. You will see nodes boot up in the `FOLLOWER` state, trigger randomized elections, vote for each other, and elect a single node as the `LEADER`.*

### 2. Run the Client CLI
The client binary is packed inside the built Docker image. You can execute client operations by invoking `docker exec` against the running containers.

#### Set a Key
Write data by sending a request to **any** node. If you talk to a follower, the client will automatically trace the redirection to the leader:
```bash
docker exec -it raft-node-1 /app/client --addr=node-1:50052 set database redis
```
*Output:*
```
[Client] Requesting 'set' for key 'database' from node at node-1:50052...
[Client] Follower redirected us to Leader at: node-0:50051
[Client] Requesting 'set' for key 'database' from node at node-0:50051...
SET operation completed successfully.
```

#### Get a Key
Query the value back from a different node:
```bash
docker exec -it raft-node-2 /app/client --addr=node-2:50053 get database
```
*Output:*
```
[Client] Requesting 'get' for key 'database' from node at node-2:50053...
GET database => redis
```

#### Delete a Key
Remove the data:
```bash
docker exec -it raft-node-0 /app/client --addr=node-0:50051 delete database
```

---

## 🧪 Verification & Fault-Tolerance Walkthrough

Let's simulate a physical node crash and verify Raft's automatic self-healing properties!

### 1. Identify the Leader
Check the docker compose logs to find which container is the current leader (e.g., `raft-node-0`).

### 2. Kill the Leader Node
Stop the leader container to simulate a hardware crash:
```bash
docker stop raft-node-0
```

### 3. Verify Leader Election
Look at the logs of `raft-node-1` and `raft-node-2`. They will detect that heartbeats from `raft-node-0` have stopped, wait for their election timeouts to expire, increment their terms, and hold an election:
```
[Node node-1] Campaigning for Leader! Term: 2
[Node node-1] ELECTION WON! Promoted to LEADER for Term 2
```

### 4. Read Data from Surviving Nodes
Confirm that the key-value store remains completely operational and returns your data even though the original leader is dead:
```bash
docker exec -it raft-node-2 /app/client --addr=node-2:50053 get database
```
*Output: `redis` (fetched safely via the newly elected leader).*

### 5. Revive the Crashed Node
Restart the crashed container:
```bash
docker start raft-node-0
```
*Watch the logs! `node-0` boots up, reads its `/data/state.json` file from disk, restores its historical log entries, detects that `node-1` is the active leader of `Term 2`, steps down to `FOLLOWER`, and receives heartbeats to sync any missed entries!*

---

## ☸️ Running on Kubernetes

This deployment uses a `StatefulSet` to ensure stable DNS resolving and PVC volumes for log persistence.

### 1. Build and Import Image
If you are using Minikube or Kind, build the Docker image and load it into the local registry:
```bash
# Build the image locally
docker build -t raft-kv-store:latest .

# For Minikube:
minikube image load raft-kv-store:latest

# For Kind:
kind load docker-image raft-kv-store:latest
```

### 2. Deploy Manifests
Create the services and StatefulSet:
```bash
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/statefulset.yaml
```

### 3. Monitor Pod Status
Wait for all three replicas (`raft-0`, `raft-1`, `raft-2`) to reach the `Running` state:
```bash
kubectl get pods -l app=raft-kv -w
```

### 4. Query the Cluster inside Kubernetes
Exec into a pod and use the compiled client binary to write data:
```bash
kubectl exec -it raft-1 -- ./client --addr=raft-1.raft-hs.default.svc.cluster.local:50051 set cloud kubernetes
```
Read the data back:
```bash
kubectl exec -it raft-2 -- ./client --addr=raft-2.raft-hs.default.svc.cluster.local:50051 get cloud
```

### 5. Access Externally
You can also connect to the cluster from outside Kubernetes by forwarding port `50051` of the headless service:
```bash
kubectl port-forward svc/raft-client 50051:50051
```
Now, you can compile and run a local client CLI to interact directly with the cluster!

---

## 📐 Mathematical Safety Guarantees

The custom engine implements the core safety guarantees defined in the **Raft proof of correctness**:

- **Election Safety**: At most one leader can be elected per term.
- **Leader Append-Only**: A leader never overwrites or truncates its log; it only appends new entries.
- **Log Matching**: If two logs contain an entry with the same index and term, then they are identical in all entries up through the given index.
- **Leader Completeness**: If a log entry is committed in a given term, that entry will be present in the logs of the leaders for all higher-numbered terms.
- **State Machine Safety**: If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index.
