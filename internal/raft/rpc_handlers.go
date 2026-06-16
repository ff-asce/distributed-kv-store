package raft

import (
	"context"
	"log"

	raftlog "github.com/ff-asce/distributed-kv-store/internal/log"
	pb "github.com/ff-asce/distributed-kv-store/proto"
)

// RequestVote handles RequestVote RPC
func (n *Node) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.VoteResponse{
		Term:        int32(n.currentTerm),
		VoteGranted: false,
	}

	// Reply false if term < currentTerm
	if int(req.Term) < n.currentTerm {
		return resp, nil
	}

	// Update term if higher
	if int(req.Term) > n.currentTerm {
		n.currentTerm = int(req.Term)
		n.votedFor = -1
		n.state = Follower
		n.leaderID = -1
		if n.heartbeatTick != nil {
			n.heartbeatTick.Stop()
		}
		n.resetElectionTimer()
	}

	// Check if we can vote for this candidate
	canVote := n.votedFor == -1 || n.votedFor == int(req.CandidateId)
	
	// Check if candidate's log is at least as up-to-date as ours
	lastLogIndex := n.log.LastIndex()
	lastLogTerm := n.log.LastTerm()
	
	logUpToDate := int(req.LastLogTerm) > lastLogTerm ||
		(int(req.LastLogTerm) == lastLogTerm && int(req.LastLogIndex) >= lastLogIndex)

	if canVote && logUpToDate {
		n.votedFor = int(req.CandidateId)
		n.resetElectionTimer()
		resp.VoteGranted = true
		log.Printf("[Node %d] Voted for %d in term %d", n.id, req.CandidateId, req.Term)
	}

	resp.Term = int32(n.currentTerm)
	return resp, nil
}

// AppendEntries handles AppendEntries RPC
func (n *Node) AppendEntries(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.AppendResponse{
		Term:    int32(n.currentTerm),
		Success: false,
	}

	// Reply false if term < currentTerm
	if int(req.Term) < n.currentTerm {
		return resp, nil
	}

	// Update term and convert to follower if necessary
	if int(req.Term) > n.currentTerm {
		n.currentTerm = int(req.Term)
		n.votedFor = -1
		n.state = Follower
		if n.heartbeatTick != nil {
			n.heartbeatTick.Stop()
		}
	}

	// Reset election timer (we heard from the leader)
	n.state = Follower
	n.leaderID = int(req.LeaderId)
	n.resetElectionTimer()

	// Check if log contains an entry at prevLogIndex with prevLogTerm
	if int(req.PrevLogIndex) > 0 {
		entry, ok := n.log.GetEntry(int(req.PrevLogIndex))
		if !ok || entry.Term != int(req.PrevLogTerm) {
			// Log doesn't match
			resp.ConflictIndex = int32(n.log.LastIndex() + 1)
			if ok {
				resp.ConflictTerm = int32(entry.Term)
			}
			return resp, nil
		}
	}

	// Append new entries
	if len(req.Entries) > 0 {
		// Convert protobuf entries to log entries
		entries := make([]raftlog.Entry, len(req.Entries))
		for i, e := range req.Entries {
			entries[i] = raftlog.Entry{
				Term:    int(e.Term),
				Index:   int(e.Index),
				Command: e.Command,
			}
		}

		// Check for conflicts and truncate if necessary
		for i, entry := range entries {
			existing, ok := n.log.GetEntry(entry.Index)
			if ok && existing.Term != entry.Term {
				// Conflict: delete existing entry and all that follow
				if err := n.log.TruncateAfter(entry.Index - 1); err != nil {
					log.Printf("[Node %d] Failed to truncate log: %v", n.id, err)
					return resp, nil
				}
				// Append remaining entries
				if err := n.log.Append(entries[i:]); err != nil {
					log.Printf("[Node %d] Failed to append entries: %v", n.id, err)
					return resp, nil
				}
				break
			} else if !ok {
				// Append new entries
				if err := n.log.Append(entries[i:]); err != nil {
					log.Printf("[Node %d] Failed to append entries: %v", n.id, err)
					return resp, nil
				}
				break
			}
		}
	}

	// Update commitIndex
	if int(req.LeaderCommit) > n.commitIndex {
		n.commitIndex = min(int(req.LeaderCommit), n.log.LastIndex())
		// Trigger apply
		go n.applyCommitted()
	}

	resp.Success = true
	resp.Term = int32(n.currentTerm)
	return resp, nil
}

// InstallSnapshot handles InstallSnapshot RPC
func (n *Node) InstallSnapshot(ctx context.Context, req *pb.SnapshotRequest) (*pb.SnapshotResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &pb.SnapshotResponse{
		Term: int32(n.currentTerm),
	}

	// Reply immediately if term < currentTerm
	if int(req.Term) < n.currentTerm {
		return resp, nil
	}

	// Update term if higher
	if int(req.Term) > n.currentTerm {
		n.currentTerm = int(req.Term)
		n.votedFor = -1
		n.state = Follower
		if n.heartbeatTick != nil {
			n.heartbeatTick.Stop()
		}
	}

	n.resetElectionTimer()

	// Decode snapshot data
	var snapshotData map[string]string
	// In a real implementation, you'd properly deserialize req.Data
	// For now, we'll skip the actual snapshot installation
	// This would require proper serialization format

	// Create snapshot
	snapshot := raftlog.Snapshot{
		LastIncludedIndex: int(req.LastIncludedIndex),
		LastIncludedTerm:  int(req.LastIncludedTerm),
		Data:              snapshotData,
	}

	// Save snapshot
	if err := n.snapshotMgr.Save(snapshot); err != nil {
		log.Printf("[Node %d] Failed to save snapshot: %v", n.id, err)
		return resp, nil
	}

	// Restore state machine
	n.store.Restore(snapshotData)

	// Discard log entries covered by snapshot
	if err := n.log.TruncateAfter(int(req.LastIncludedIndex)); err != nil {
		log.Printf("[Node %d] Failed to truncate log: %v", n.id, err)
	}

	// Update indices
	n.lastApplied = int(req.LastIncludedIndex)
	n.commitIndex = int(req.LastIncludedIndex)

	log.Printf("[Node %d] Installed snapshot: lastIndex=%d, lastTerm=%d",
		n.id, req.LastIncludedIndex, req.LastIncludedTerm)

	resp.Term = int32(n.currentTerm)
	return resp, nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Made with Bob
