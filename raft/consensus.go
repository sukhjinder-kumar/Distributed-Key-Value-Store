package raft

import (
	"context"
	"log"
	"strings"
	"sync"
	"time"

	"distributed-kv-store/pb"
)

// RequestVote handles the incoming voting request from candidates.
func (rn *RaftNode) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	res := &pb.RequestVoteResponse{
		Term:        rn.currentTerm,
		VoteGranted: false,
	}

	// 1. Reply false if term < currentTerm (Section 5.1 of Raft paper)
	if req.Term < rn.currentTerm {
		return res, nil
	}

	// If term is higher, update term and step down to follower
	if req.Term > rn.currentTerm {
		rn.currentTerm = req.Term
		rn.state = Follower
		rn.votedFor = ""
		rn.persistState()
		rn.resetElectionTimeout()
		rn.lastHeartbeatTime = time.Now()
	}

	// 2. If votedFor is null or candidateId, and candidate’s log is at least
	// as up-to-date as receiver’s log, grant vote (Section 5.2, 5.4)
	lastLogIndex := int64(len(rn.raftLog) - 1)
	lastLogTerm := rn.raftLog[lastLogIndex].Term

	logUpToDate := false
	if req.LastLogTerm > lastLogTerm {
		logUpToDate = true
	} else if req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex {
		logUpToDate = true
	}

	if (rn.votedFor == "" || rn.votedFor == req.CandidateId) && logUpToDate {
		rn.votedFor = req.CandidateId
		rn.persistState()
		res.VoteGranted = true

		// Reset election timeout as we granted a vote to another node
		rn.lastHeartbeatTime = time.Now()
		log.Printf("[Node %s] Voted for candidate %s in Term %d", rn.id, req.CandidateId, rn.currentTerm)
	}

	res.Term = rn.currentTerm
	return res, nil
}

// AppendEntries processes heartbeats or log replication updates from the leader.
func (rn *RaftNode) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	res := &pb.AppendEntriesResponse{
		Term:    rn.currentTerm,
		Success: false,
	}

	// 1. Reply false if term < currentTerm (Section 5.1)
	if req.Term < rn.currentTerm {
		return res, nil
	}

	// If term is higher or we are a candidate/leader receiving a message from a valid leader
	if req.Term > rn.currentTerm || rn.state != Follower {
		rn.currentTerm = req.Term
		rn.state = Follower
		rn.votedFor = req.LeaderId // Keep track of current leader
		rn.persistState()
	}

	// Reset election timer on receiving valid AppendEntries
	rn.lastHeartbeatTime = time.Now()

	// 2. Reply false if log doesn’t contain an entry at prevLogIndex
	// whose term matches prevLogTerm (Section 5.3)
	lastLogIndex := int64(len(rn.raftLog) - 1)
	if req.PrevLogIndex > lastLogIndex {
		// Log is too short. Fast conflict recovery parameters:
		res.ConflictIndex = lastLogIndex + 1
		res.ConflictTerm = -1
		return res, nil
	}

	if rn.raftLog[req.PrevLogIndex].Term != req.PrevLogTerm {
		// Term mismatch. Fast conflict recovery:
		res.ConflictTerm = rn.raftLog[req.PrevLogIndex].Term
		// Find first index of that conflicting term
		var firstIndex int64 = 1
		for i := req.PrevLogIndex; i >= 1; i-- {
			if rn.raftLog[i].Term != res.ConflictTerm {
				firstIndex = i + 1
				break
			}
		}
		res.ConflictIndex = firstIndex
		return res, nil
	}

	// 3. If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it (Section 5.3)
	for i, entry := range req.Entries {
		index := req.PrevLogIndex + 1 + int64(i)
		if index <= lastLogIndex {
			if rn.raftLog[index].Term != entry.Term {
				log.Printf("[Node %s] Term conflict at index %d (local term %d, leader term %d). Truncating log.",
					rn.id, index, rn.raftLog[index].Term, entry.Term)
				rn.raftLog = rn.raftLog[:index]
				rn.persistState()
				break
			}
		}
	}

	// 4. Append any new entries not already in the log
	lastLogIndex = int64(len(rn.raftLog) - 1)
	for i, entry := range req.Entries {
		index := req.PrevLogIndex + 1 + int64(i)
		if index > lastLogIndex {
			rn.raftLog = append(rn.raftLog, LogEntry{
				Index:   entry.Index,
				Term:    entry.Term,
				Command: entry.Command,
			})
			rn.persistState()
			lastLogIndex = index
		}
	}

	// 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if req.LeaderCommit > rn.commitIndex {
		lastNewEntryIndex := req.PrevLogIndex + int64(len(req.Entries))
		var newCommitIndex int64
		if req.LeaderCommit < lastNewEntryIndex {
			newCommitIndex = req.LeaderCommit
		} else {
			newCommitIndex = lastNewEntryIndex
		}
		if newCommitIndex > rn.commitIndex {
			rn.commitIndex = newCommitIndex
			// Signal background applier to update the state machine
			select {
			case rn.applyChan <- struct{}{}:
			default:
			}
		}
	}

	res.Success = true
	res.Term = rn.currentTerm
	return res, nil
}

// sendAppendEntriesToPeers sends AppendEntries updates to all peers in parallel.
// MUST only be called when this node is LEADER.
func (rn *RaftNode) sendAppendEntriesToPeers() {
	rn.mu.Lock()
	term := rn.currentTerm
	leaderID := rn.id
	commitIdx := rn.commitIndex
	rn.mu.Unlock()

	var wg sync.WaitGroup
	for peerID := range rn.peers {
		if peerID == rn.id {
			continue
		}

		wg.Add(1)
		go func(pid string) {
			defer wg.Done()

			rn.mu.Lock()
			// If we stepped down, return
			if rn.state != Leader || rn.currentTerm != term {
				rn.mu.Unlock()
				return
			}

			prevLogIndex := rn.nextIndex[pid] - 1
			if prevLogIndex < 0 {
				prevLogIndex = 0
			}
			prevLogTerm := rn.raftLog[prevLogIndex].Term

			// Slice entries from nextIndex to end of local log
			var entries []*pb.LogEntry
			for i := rn.nextIndex[pid]; i < int64(len(rn.raftLog)); i++ {
				entries = append(entries, &pb.LogEntry{
					Index:   rn.raftLog[i].Index,
					Term:    rn.raftLog[i].Term,
					Command: rn.raftLog[i].Command,
				})
			}
			rn.mu.Unlock()

			client, err := rn.getPeerClient(pid)
			if err != nil {
				return
			}

			req := &pb.AppendEntriesRequest{
				Term:         term,
				LeaderId:     leaderID,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIdx,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			res, err := client.AppendEntries(ctx, req)
			if err != nil {
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			if res.Term > rn.currentTerm {
				rn.currentTerm = res.Term
				rn.state = Follower
				rn.votedFor = ""
				rn.persistState()
				rn.resetElectionTimeout()
				rn.lastHeartbeatTime = time.Now()
				return
			}

			if rn.state != Leader || rn.currentTerm != term {
				return
			}

			if res.Success {
				// Log replication successful for this follower, update counters
				rn.nextIndex[pid] = prevLogIndex + int64(len(entries)) + 1
				rn.matchIndex[pid] = prevLogIndex + int64(len(entries))
				rn.updateCommitIndex()
			} else {
				// Failed replication, step back nextIndex using conflict optimization or standard decrement
				if res.ConflictIndex > 0 {
					rn.nextIndex[pid] = res.ConflictIndex
				} else {
					rn.nextIndex[pid] = rn.nextIndex[pid] - 1
					if rn.nextIndex[pid] < 1 {
						rn.nextIndex[pid] = 1
					}
				}
			}
		}(peerID)
	}
	wg.Wait()
}

// Propose proposes a command to the Raft log. Returns true if leadership was held and entry was proposed.
// It will wait for the entry to be committed, ensuring strict linearizability for writes.
func (rn *RaftNode) Propose(command string) bool {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return false
	}

	newIndex := int64(len(rn.raftLog))
	term := rn.currentTerm
	entry := LogEntry{
		Index:   newIndex,
		Term:    term,
		Command: command,
	}

	rn.raftLog = append(rn.raftLog, entry)
	rn.persistState()

	// Update local leader status
	rn.matchIndex[rn.id] = newIndex
	rn.nextIndex[rn.id] = newIndex + 1
	rn.mu.Unlock()

	log.Printf("[Node %s] Proposed log entry index %d in Term %d: %s", rn.id, newIndex, term, command)

	// Periodically poll till committed, or block on a channel
	// We can use a simple poll for high correctness and simplicity
	timeout := time.After(2 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			return false
		case <-rn.shutdownChan:
			return false
		case <-ticker.C:
			rn.mu.RLock()
			isLeader := rn.state == Leader
			currentTerm := rn.currentTerm
			committed := rn.commitIndex >= newIndex
			rn.mu.RUnlock()

			if !isLeader || currentTerm != term {
				return false
			}
			if committed {
				return true
			}
		}
	}
}

// updateCommitIndex checks if there is a higher commitIndex that has been replicated to a majority of servers.
// MUST be called holding rn.mu write lock.
func (rn *RaftNode) updateCommitIndex() {
	neededMajority := (len(rn.peers) / 2) + 1

	for N := int64(len(rn.raftLog) - 1); N > rn.commitIndex; N-- {
		// Raft only commits entries from the current term directly (Section 5.4.2)
		if rn.raftLog[N].Term == rn.currentTerm {
			replicatedCount := 1 // We have it ourselves

			for peerID := range rn.peers {
				if peerID != rn.id && rn.matchIndex[peerID] >= N {
					replicatedCount++
				}
			}

			if replicatedCount >= neededMajority {
				rn.commitIndex = N
				log.Printf("[Node %s] Advanced CommitIndex to %d (Term %d)", rn.id, N, rn.currentTerm)
				// Signal applier
				select {
				case rn.applyChan <- struct{}{}:
				default:
				}
				break
			}
		}
	}
}

// runApplyLoop reads committed logs and applies them to the state machine sequentially.
func (rn *RaftNode) runApplyLoop() {
	for {
		select {
		case <-rn.shutdownChan:
			return
		case <-rn.applyChan:
			rn.mu.Lock()
			for rn.commitIndex > rn.lastApplied {
				rn.lastApplied++
				entry := rn.raftLog[rn.lastApplied]
				rn.applyEntry(entry)
				log.Printf("[Node %s] Applied index %d to state machine. Command: '%s'", rn.id, rn.lastApplied, entry.Command)
			}
			rn.mu.Unlock()
		}
	}
}

// applyEntry executes a write operation on the underlying key-value store.
// MUST be called holding the write lock (during startup or within runApplyLoop).
func (rn *RaftNode) applyEntry(entry LogEntry) {
	if entry.Command == "" {
		return
	}

	parts := strings.SplitN(entry.Command, ":", 3)
	if len(parts) < 2 {
		return
	}

	op := parts[0]
	key := parts[1]

	switch op {
	case "SET":
		if len(parts) == 3 {
			rn.kvStore.Set(key, parts[2])
		}
	case "DEL":
		rn.kvStore.Delete(key)
	}
}
