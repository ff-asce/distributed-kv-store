package api

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/ff-asce/distributed-kv-store/internal/kv"
	"github.com/ff-asce/distributed-kv-store/internal/raft"
)

// Handler handles HTTP API requests
type Handler struct {
	node *raft.Node
}

// NewHandler creates a new API handler
func NewHandler(node *raft.Node) *Handler {
	return &Handler{node: node}
}

// ServeHTTP implements http.Handler
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// CORS headers
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	// Route requests
	if strings.HasPrefix(r.URL.Path, "/v1/kv/") {
		h.handleKV(w, r)
	} else if r.URL.Path == "/v1/status" {
		h.handleStatus(w, r)
	} else {
		http.NotFound(w, r)
	}
}

// handleKV handles KV operations
func (h *Handler) handleKV(w http.ResponseWriter, r *http.Request) {
	// Extract key from path
	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	if key == "" {
		http.Error(w, "key required", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case "GET":
		h.handleGet(w, r, key)
	case "PUT":
		h.handlePut(w, r, key)
	case "DELETE":
		h.handleDelete(w, r, key)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleGet retrieves a value
func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	value, ok := h.node.Get(key)
	if !ok {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"key":   key,
		"value": value,
	})
}

// handlePut sets a value
func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	// Check if we're the leader
	state, _, leaderID := h.node.GetState()
	if state != raft.Leader {
		// Redirect to leader
		w.Header().Set("Leader-Hint", fmt.Sprintf("%d", leaderID))
		http.Error(w, fmt.Sprintf("not leader (leader: %d)", leaderID), http.StatusTemporaryRedirect)
		return
	}

	// Read value from body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	value := string(body)

	// Propose command
	cmd := kv.Command{
		Op:    "SET",
		Key:   key,
		Value: value,
	}

	if err := h.node.Propose(cmd); err != nil {
		log.Printf("Failed to propose: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{
		"status": "ok",
		"key":    key,
	})
}

// handleDelete deletes a key
func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	// Check if we're the leader
	state, _, leaderID := h.node.GetState()
	if state != raft.Leader {
		// Redirect to leader
		w.Header().Set("Leader-Hint", fmt.Sprintf("%d", leaderID))
		http.Error(w, fmt.Sprintf("not leader (leader: %d)", leaderID), http.StatusTemporaryRedirect)
		return
	}

	// Propose command
	cmd := kv.Command{
		Op:  "DELETE",
		Key: key,
	}

	if err := h.node.Propose(cmd); err != nil {
		log.Printf("Failed to propose: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// handleStatus returns cluster status
func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	state, term, leaderID := h.node.GetState()
	commitIndex := h.node.GetCommitIndex()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id":      h.node.id,
		"state":        state.String(),
		"term":         term,
		"leader_id":    leaderID,
		"commit_index": commitIndex,
	})
}

// Made with Bob
