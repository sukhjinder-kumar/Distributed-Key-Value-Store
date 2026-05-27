package raft

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"distributed-kv-store/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// NodeState represents the current state of a Raft node.
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "FOLLOWER"
	case Candidate:
		return "CANDIDATE"
	case Leader:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}

// RaftNode represents a single containerized node participating in Raft consensus.
type RaftNode struct {
	mu        sync.RWMutex
	id        string
	peers     map[string]string // Peer ID -> gRPC address
	state     NodeState
	storage   *Storage
	kvStore   *InMemoryKVStore

	// Persistent state on all servers
	currentTerm int64
	votedFor    string
	raftLog     []LogEntry

	// Volatile state on all servers
	commitIndex int64
	lastApplied int64

	// Volatile state on leaders (re-initialized after election)
	nextIndex  map[string]int64
	matchIndex map[string]int64

	// Channels and timing
	resetElectionChan chan struct{}
	applyChan         chan struct{}
	shutdownChan      chan struct{}

	electionTimeout   time.Duration
	lastHeartbeatTime time.Time

	// gRPC peer clients cache
	peerClients   map[string]pb.RaftServiceClient
	peerConns     map[string]*grpc.ClientConn
	clientsLock   sync.Mutex
}

// NewRaftNode creates and initializes a RaftNode.
func NewRaftNode(id string, peers map[string]string, storagePath string, kvStore *InMemoryKVStore) (*RaftNode, error) {
	storage := NewStorage(storagePath)
	state, err := storage.Load()
	if err != nil {
		return nil, fmt.Errorf("failed to load persistent state: %w", err)
	}

	rn := &RaftNode{
		id:                id,
		peers:             peers,
		state:             Follower,
		storage:           storage,
		kvStore:           kvStore,
		currentTerm:       state.CurrentTerm,
		votedFor:          state.VotedFor,
		raftLog:           state.Log,
		commitIndex:       0,
		lastApplied:       0,
		resetElectionChan: make(chan struct{}, 1),
		applyChan:         make(chan struct{}, 10),
		shutdownChan:      make(chan struct{}),
		peerClients:       make(map[string]pb.RaftServiceClient),
		peerConns:         make(map[string]*grpc.ClientConn),
	}

	rn.resetElectionTimeout()
	rn.lastHeartbeatTime = time.Now()

	// Apply any historically committed logs (replaying local logs to recover state on startup)
	// Note: Without strict metadata persistence of commitIndex, standard Raft recovers this through leader heartbeats.
	// However, we can safely replay all saved logs on startup to rebuild the in-memory state machine.
	// Since write commands are idempotent (SET/DEL), replaying the entire log is safe.
	rn.replayLogToStateMachine()

	return rn, nil
}

// Start launches the background goroutines for the Raft node's lifecycle.
func (rn *RaftNode) Start() {
	go rn.runElectionLoop()
	go rn.runApplyLoop()
	log.Printf("[Node %s] Started in FOLLOWER state. Term: %d, Log Length: %d", rn.id, rn.currentTerm, len(rn.raftLog))
}

// Stop shuts down background loops and closes network connections.
func (rn *RaftNode) Stop() {
	close(rn.shutdownChan)
	rn.clientsLock.Lock()
	defer rn.clientsLock.Unlock()
	for peerID, conn := range rn.peerConns {
		_ = conn.Close()
		log.Printf("[Node %s] Closed gRPC connection to peer %s", rn.id, peerID)
	}
}

// GetState returns the current term and whether this node is the leader.
func (rn *RaftNode) GetState() (int64, bool) {
	rn.mu.RLock()
	defer rn.mu.RUnlock()
	return rn.currentTerm, rn.state == Leader
}

// GetID returns the node's unique identifier.
func (rn *RaftNode) GetID() string {
	return rn.id
}

// GetLeaderID returns the ID of who this node believes the leader is.
// Returns empty string if unknown.
func (rn *RaftNode) GetLeaderID() string {
	rn.mu.RLock()
	defer rn.mu.RUnlock()
	if rn.state == Leader {
		return rn.id
	}
	// In consensus.go, we will set leaderHint on AppendEntries. We can use votedFor as a heuristic,
	// or standard leader tracking. Let's return votedFor if it is set.
	return rn.votedFor
}

// persistStateSaves saves the term, votedFor, and log atomically. MUST be called with write lock.
func (rn *RaftNode) persistState() {
	state := &PersistentState{
		CurrentTerm: rn.currentTerm,
		VotedFor:    rn.votedFor,
		Log:         rn.raftLog,
	}
	if err := rn.storage.Save(state); err != nil {
		log.Printf("[Node %s] CRITICAL: Failed to persist Raft state to disk: %v", rn.id, err)
	}
}

// resetElectionTimeout randomizes the election timeout between 150ms and 300ms.
func (rn *RaftNode) resetElectionTimeout() {
	// Raft recommends randomized timeouts to prevent split votes.
	rn.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
}

// getPeerClient returns a cached gRPC client for a peer, or establishes a new connection if needed.
func (rn *RaftNode) getPeerClient(peerID string) (pb.RaftServiceClient, error) {
	rn.clientsLock.Lock()
	defer rn.clientsLock.Unlock()

	if client, ok := rn.peerClients[peerID]; ok {
		return client, nil
	}

	addr, ok := rn.peers[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer ID: %s", peerID)
	}

	// Connect with insecure credentials for local cluster simplicity.
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock(), grpc.WithTimeout(50*time.Millisecond))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to peer %s at %s: %v", peerID, addr, err)
	}

	client := pb.NewRaftServiceClient(conn)
	rn.peerClients[peerID] = client
	rn.peerConns[peerID] = conn
	return client, nil
}

// runElectionLoop runs the core timer logic that triggers elections if heartbeats timeout.
func (rn *RaftNode) runElectionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rn.shutdownChan:
			return
		case <-rn.resetElectionChan:
			rn.mu.Lock()
			rn.lastHeartbeatTime = time.Now()
			rn.mu.Unlock()
		case <-ticker.C:
			rn.mu.Lock()
			state := rn.state
			lastHeartbeat := rn.lastHeartbeatTime
			timeout := rn.electionTimeout
			rn.mu.Unlock()

			if state != Leader && time.Since(lastHeartbeat) >= timeout {
				rn.startElection()
			}
		}
	}
}

// startElection transitions node state to CANDIDATE and gathers votes.
func (rn *RaftNode) startElection() {
	rn.mu.Lock()
	rn.state = Candidate
	rn.currentTerm++
	rn.votedFor = rn.id
	rn.persistState()
	rn.resetElectionTimeout()
	rn.lastHeartbeatTime = time.Now()

	term := rn.currentTerm
	lastLogIndex := int64(len(rn.raftLog) - 1)
	lastLogTerm := rn.raftLog[lastLogIndex].Term
	rn.mu.Unlock()

	log.Printf("[Node %s] Campaigning for Leader! Term: %d, LastLogIndex: %d, LastLogTerm: %d", rn.id, term, lastLogIndex, lastLogTerm)

	votesReceived := 1 // Vote for ourselves
	var votesMutex sync.Mutex

	var wg sync.WaitGroup
	for peerID := range rn.peers {
		if peerID == rn.id {
			continue
		}

		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			client, err := rn.getPeerClient(pid)
			if err != nil {
				// Peer might be down, skip
				return
			}

			req := &pb.RequestVoteRequest{
				Term:         term,
				CandidateId:  rn.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			res, err := client.RequestVote(ctx, req)
			if err != nil {
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			// If peer has a higher term, step down immediately to follower
			if res.Term > rn.currentTerm {
				rn.currentTerm = res.Term
				rn.state = Follower
				rn.votedFor = ""
				rn.persistState()
				rn.resetElectionTimeout()
				rn.lastHeartbeatTime = time.Now()
				return
			}

			if rn.state == Candidate && res.VoteGranted && res.Term == rn.currentTerm {
				votesMutex.Lock()
				votesReceived++
				neededVotes := (len(rn.peers) / 2) + 1
				if votesReceived >= neededVotes {
					rn.becomeLeader()
				}
				votesMutex.Unlock()
			}
		}(peerID)
	}
	wg.Wait()
}

// becomeLeader transitions the candidate to leader and initializes operational logs.
// MUST be called holding rn.mu or when votesMutex is locked and state remains Candidate.
func (rn *RaftNode) becomeLeader() {
	if rn.state == Leader {
		return
	}
	rn.state = Leader
	log.Printf("[Node %s] ELECTION WON! Promoted to LEADER for Term %d", rn.id, rn.currentTerm)

	rn.nextIndex = make(map[string]int64)
	rn.matchIndex = make(map[string]int64)

	lastLogIndex := int64(len(rn.raftLog) - 1)
	for peerID := range rn.peers {
		if peerID != rn.id {
			rn.nextIndex[peerID] = lastLogIndex + 1
			rn.matchIndex[peerID] = 0
		}
	}

	// Start sending heartbeats immediately to assert authority
	go rn.runHeartbeatLoop(rn.currentTerm)
}

// runHeartbeatLoop sends AppendEntries periodically as long as the term holds.
func (rn *RaftNode) runHeartbeatLoop(term int64) {
	ticker := time.NewTicker(50 * time.Millisecond) // Standard 50ms heartbeat
	defer ticker.Stop()

	for {
		select {
		case <-rn.shutdownChan:
			return
		case <-ticker.C:
			rn.mu.Lock()
			currentTerm := rn.currentTerm
			currentState := rn.state
			rn.mu.Unlock()

			if currentState != Leader || currentTerm != term {
				return
			}

			rn.sendAppendEntriesToPeers()
		}
	}
}

// replayLogToStateMachine re-applies all locally saved persistent logs on startup.
func (rn *RaftNode) replayLogToStateMachine() {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	for i := 1; i < len(rn.raftLog); i++ {
		entry := rn.raftLog[i]
		rn.applyEntry(entry)
		rn.lastApplied = entry.Index
	}
	log.Printf("[Node %s] Replayed %d logs on boot. Local store matches historical state.", rn.id, len(rn.raftLog)-1)
}

// GetKVStore returns the underlying state machine store.
func (rn *RaftNode) GetKVStore() *InMemoryKVStore {
	return rn.kvStore
}

// GetLeaderAddress returns the gRPC address of the current leader node.
func (rn *RaftNode) GetLeaderAddress() string {
	rn.mu.RLock()
	defer rn.mu.RUnlock()

	if rn.state == Leader {
		return rn.peers[rn.id]
	}

	// We set rn.votedFor to req.LeaderId when receiving heartbeats.
	// Look up the address in our peers list.
	if addr, ok := rn.peers[rn.votedFor]; ok {
		return addr
	}

	return ""
}

