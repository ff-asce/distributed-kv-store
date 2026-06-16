package raft

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/ff-asce/distributed-kv-store/internal/kv"
	raftlog "github.com/ff-asce/distributed-kv-store/internal/log"
	pb "github.com/ff-asce/distributed-kv-store/proto"
)

// NodeState represents the state of a Raft node
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Config holds Raft configuration
type Config struct {
	NodeID              int
	Peers               []string // Peer addresses (excluding self)
	ElectionTimeoutMin  time.Duration
	ElectionTimeoutMax  time.Duration
	HeartbeatInterval   time.Duration
	SnapshotThreshold   int
}

// Node represents a Raft node
type Node struct {
	mu sync.RWMutex

	// Configuration
	config Config
	id     int
	peers  []string

	// Persistent state
	currentTerm int
	votedFor    int // -1 if none
	log         *raftlog.WAL

	// Volatile state
	commitIndex int
	lastApplied int
	state       NodeState
	leaderID    int

	// Leader state (reinitialized after election)
	nextIndex  map[int]int
	matchIndex map[int]int

	// Channels
	applyCh       chan raftlog.Entry
	shutdownCh    chan struct{}
	electionTimer *time.Timer
	heartbeatTick *time.Ticker

	// KV store
	store *kv.Store

	// Snapshot manager
	snapshotMgr *raftlog.SnapshotManager

	// RPC clients (set externally)
	rpcClients map[int]pb.RaftClient
}

// NewNode creates a new Raft node
func NewNode(config Config, dataDir string) (*Node, error) {
	// Create WAL
	wal, err := raftlog.NewWAL(dataDir)
	if err != nil {
		return nil, fmt.Errorf("create WAL: %w", err)
	}

	// Create snapshot manager
	snapshotMgr, err := raftlog.NewSnapshotManager(dataDir)
	if err != nil {
		return nil, fmt.Errorf("create snapshot manager: %w", err)
	}

	// Create KV store
	store := kv.NewStore()

	// Load snapshot if exists
	snapshot, err := snapshotMgr.Load()
	if err != nil {
		return nil, fmt.Errorf("load snapshot: %w", err)
	}
	if snapshot != nil {
		store.Restore(snapshot.Data)
		log.Printf("[Node %d] Loaded snapshot: lastIndex=%d, lastTerm=%d, keys=%d",
			config.NodeID, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, len(snapshot.Data))
	}

	node := &Node{
		config:      config,
		id:          config.NodeID,
		peers:       config.Peers,
		currentTerm: 0,
		votedFor:    -1,
		log:         wal,
		commitIndex: 0,
		lastApplied: 0,
		state:       Follower,
		leaderID:    -1,
		nextIndex:   make(map[int]int),
		matchIndex:  make(map[int]int),
		applyCh:     make(chan raftlog.Entry, 100),
		shutdownCh:  make(chan struct{}),
		store:       store,
		snapshotMgr: snapshotMgr,
		rpcClients:  make(map[int]pb.RaftClient),
	}

	// Start election timer
	node.resetElectionTimer()

	// Start apply goroutine
	go node.applyLoop()

	return node, nil
}

// Start starts the Raft node
func (n *Node) Start() {
	log.Printf("[Node %d] Starting as %s", n.id, n.state)
	go n.run()
}

// Shutdown stops the Raft node
func (n *Node) Shutdown() {
	close(n.shutdownCh)
	n.log.Close()
}

// run is the main event loop
func (n *Node) run() {
	for {
		select {
		case <-n.shutdownCh:
			return
		case <-n.electionTimer.C:
			n.startElection()
		case <-n.heartbeatTick.C:
			if n.isLeader() {
				n.sendHeartbeats()
			}
		}
	}
}

// startElection initiates a new election
func (n *Node) startElection() {
	n.mu.Lock()
	
	// Increment term and vote for self
	n.currentTerm++
	n.votedFor = n.id
	n.state = Candidate
	n.leaderID = -1
	currentTerm := n.currentTerm
	
	log.Printf("[Node %d] Starting election for term %d", n.id, currentTerm)
	
	// Reset election timer
	n.resetElectionTimer()
	n.mu.Unlock()

	// Request votes from all peers
	votes := 1 // Vote for self
	var votesMu sync.Mutex
	var wg sync.WaitGroup

	lastLogIndex := n.log.LastIndex()
	lastLogTerm := n.log.LastTerm()

	for peerID, client := range n.rpcClients {
		wg.Add(1)
		go func(id int, c pb.RaftClient) {
			defer wg.Done()

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			req := &pb.VoteRequest{
				Term:         int32(currentTerm),
				CandidateId:  int32(n.id),
				LastLogIndex: int32(lastLogIndex),
				LastLogTerm:  int32(lastLogTerm),
			}

			resp, err := c.RequestVote(ctx, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Check if we're still a candidate in the same term
			if n.state != Candidate || n.currentTerm != currentTerm {
				return
			}

			// Update term if higher
			if int(resp.Term) > n.currentTerm {
				n.currentTerm = int(resp.Term)
				n.state = Follower
				n.votedFor = -1
				n.resetElectionTimer()
				return
			}

			// Count vote
			if resp.VoteGranted {
				votesMu.Lock()
				votes++
				votesMu.Unlock()
			}
		}(peerID, client)
	}

	wg.Wait()

	n.mu.Lock()
	defer n.mu.Unlock()

	// Check if we won the election
	if n.state == Candidate && votes > (len(n.rpcClients)+1)/2 {
		log.Printf("[Node %d] Won election for term %d with %d votes", n.id, currentTerm, votes)
		n.becomeLeader()
	}
}

// becomeLeader transitions the node to leader state
func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id

	// Initialize leader state
	lastLogIndex := n.log.LastIndex()
	for peerID := range n.rpcClients {
		n.nextIndex[peerID] = lastLogIndex + 1
		n.matchIndex[peerID] = 0
	}

	// Stop election timer, start heartbeat ticker
	n.electionTimer.Stop()
	n.heartbeatTick = time.NewTicker(n.config.HeartbeatInterval)

	log.Printf("[Node %d] Became leader for term %d", n.id, n.currentTerm)

	// Send initial heartbeats
	go n.sendHeartbeats()
}

// sendHeartbeats sends AppendEntries RPCs to all peers
func (n *Node) sendHeartbeats() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}
	currentTerm := n.currentTerm
	n.mu.RUnlock()

	for peerID, client := range n.rpcClients {
		go n.sendAppendEntries(peerID, client, currentTerm)
	}
}

// sendAppendEntries sends AppendEntries RPC to a peer
func (n *Node) sendAppendEntries(peerID int, client pb.RaftClient, term int) {
	n.mu.RLock()
	
	if n.state != Leader || n.currentTerm != term {
		n.mu.RUnlock()
		return
	}

	nextIdx := n.nextIndex[peerID]
	prevLogIndex := nextIdx - 1
	prevLogTerm := 0
	
	if prevLogIndex > 0 {
		if entry, ok := n.log.GetEntry(prevLogIndex); ok {
			prevLogTerm = entry.Term
		}
	}

	// Get entries to send
	entries := n.log.GetEntries(nextIdx)
	pbEntries := make([]*pb.LogEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &pb.LogEntry{
			Term:    int32(e.Term),
			Index:   int32(e.Index),
			Command: e.Command,
		}
	}

	req := &pb.AppendRequest{
		Term:         int32(n.currentTerm),
		LeaderId:     int32(n.id),
		PrevLogIndex: int32(prevLogIndex),
		PrevLogTerm:  int32(prevLogTerm),
		Entries:      pbEntries,
		LeaderCommit: int32(n.commitIndex),
	}

	n.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	resp, err := client.AppendEntries(ctx, req)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Check if we're still leader in the same term
	if n.state != Leader || n.currentTerm != term {
		return
	}

	// Update term if higher
	if int(resp.Term) > n.currentTerm {
		n.currentTerm = int(resp.Term)
		n.state = Follower
		n.votedFor = -1
		n.heartbeatTick.Stop()
		n.resetElectionTimer()
		return
	}

	if resp.Success {
		// Update nextIndex and matchIndex
		n.matchIndex[peerID] = prevLogIndex + len(entries)
		n.nextIndex[peerID] = n.matchIndex[peerID] + 1

		// Update commitIndex
		n.updateCommitIndex()
	} else {
		// Decrement nextIndex and retry
		if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
	}
}

// updateCommitIndex updates the commit index based on matchIndex
func (n *Node) updateCommitIndex() {
	// Find the highest index replicated on a majority
	for i := n.log.LastIndex(); i > n.commitIndex; i-- {
		count := 1 // Count self
		for _, matchIdx := range n.matchIndex {
			if matchIdx >= i {
				count++
			}
		}

		// Check if replicated on majority
		if count > (len(n.rpcClients)+1)/2 {
			// Verify term matches current term (safety)
			if entry, ok := n.log.GetEntry(i); ok && entry.Term == n.currentTerm {
				n.commitIndex = i
				log.Printf("[Node %d] Updated commitIndex to %d", n.id, i)
				
				// Trigger apply
				go n.applyCommitted()
				break
			}
		}
	}
}

// applyCommitted applies committed entries to the state machine
func (n *Node) applyCommitted() {
	n.mu.Lock()
	defer n.mu.Unlock()

	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		if entry, ok := n.log.GetEntry(n.lastApplied); ok {
			n.applyCh <- entry
		}
	}
}

// applyLoop applies entries to the KV store
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.shutdownCh:
			return
		case entry := <-n.applyCh:
			cmd, err := kv.DecodeCommand(entry.Command)
			if err != nil {
				log.Printf("[Node %d] Failed to decode command: %v", n.id, err)
				continue
			}
			n.store.Apply(cmd)
			log.Printf("[Node %d] Applied entry %d: %s %s", n.id, entry.Index, cmd.Op, cmd.Key)

			// Check if snapshot needed
			if n.log.Len() > n.config.SnapshotThreshold {
				go n.takeSnapshot()
			}
		}
	}
}

// takeSnapshot creates a snapshot and compacts the log
func (n *Node) takeSnapshot() {
	n.mu.Lock()
	
	lastApplied := n.lastApplied
	if lastApplied == 0 {
		n.mu.Unlock()
		return
	}

	entry, ok := n.log.GetEntry(lastApplied)
	if !ok {
		n.mu.Unlock()
		return
	}

	snapshot := raftlog.Snapshot{
		LastIncludedIndex: lastApplied,
		LastIncludedTerm:  entry.Term,
		Data:              n.store.Snapshot(),
	}

	n.mu.Unlock()

	// Save snapshot
	if err := n.snapshotMgr.Save(snapshot); err != nil {
		log.Printf("[Node %d] Failed to save snapshot: %v", n.id, err)
		return
	}

	// Truncate log
	if err := n.log.TruncateAfter(lastApplied); err != nil {
		log.Printf("[Node %d] Failed to truncate log: %v", n.id, err)
		return
	}

	log.Printf("[Node %d] Created snapshot: lastIndex=%d, lastTerm=%d, keys=%d",
		n.id, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, len(snapshot.Data))
}

// resetElectionTimer resets the election timeout with a random duration
func (n *Node) resetElectionTimer() {
	timeout := n.config.ElectionTimeoutMin + 
		time.Duration(rand.Int63n(int64(n.config.ElectionTimeoutMax-n.config.ElectionTimeoutMin)))
	
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		n.electionTimer.Stop()
		n.electionTimer.Reset(timeout)
	}
}

// Propose proposes a new command to the cluster
func (n *Node) Propose(cmd kv.Command) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return fmt.Errorf("not leader (current leader: %d)", n.leaderID)
	}

	// Encode command
	data, err := kv.EncodeCommand(cmd)
	if err != nil {
		return fmt.Errorf("encode command: %w", err)
	}

	// Create log entry
	entry := raftlog.Entry{
		Term:    n.currentTerm,
		Index:   n.log.LastIndex() + 1,
		Command: data,
	}

	// Append to log
	if err := n.log.Append([]raftlog.Entry{entry}); err != nil {
		return fmt.Errorf("append to log: %w", err)
	}

	log.Printf("[Node %d] Proposed entry %d: %s %s", n.id, entry.Index, cmd.Op, cmd.Key)

	// Trigger replication
	go n.sendHeartbeats()

	return nil
}

// Get retrieves a value from the KV store
func (n *Node) Get(key string) (string, bool) {
	return n.store.Get(key)
}

// GetState returns the current state of the node
func (n *Node) GetState() (NodeState, int, int) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state, n.currentTerm, n.leaderID
}

// GetCommitIndex returns the current commit index
func (n *Node) GetCommitIndex() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.commitIndex
}

// isLeader checks if the node is the leader
func (n *Node) isLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == Leader
}

// SetRPCClients sets the RPC clients for peer communication
func (n *Node) SetRPCClients(clients map[int]pb.RaftClient) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.rpcClients = clients
}

// Made with Bob
