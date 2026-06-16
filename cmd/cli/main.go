package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]
	baseURL := os.Getenv("KV_ADDR")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}

	switch command {
	case "get":
		if len(os.Args) < 3 {
			fmt.Println("Usage: cli get <key>")
			os.Exit(1)
		}
		get(baseURL, os.Args[2])

	case "set":
		if len(os.Args) < 4 {
			fmt.Println("Usage: cli set <key> <value>")
			os.Exit(1)
		}
		set(baseURL, os.Args[2], os.Args[3])

	case "delete":
		if len(os.Args) < 3 {
			fmt.Println("Usage: cli delete <key>")
			os.Exit(1)
		}
		delete(baseURL, os.Args[2])

	case "status":
		status(baseURL)

	default:
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage: cli <command> [args]")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  get <key>         Get a value")
	fmt.Println("  set <key> <value> Set a value")
	fmt.Println("  delete <key>      Delete a key")
	fmt.Println("  status            Show cluster status")
	fmt.Println()
	fmt.Println("Environment:")
	fmt.Println("  KV_ADDR           Base URL (default: http://localhost:8080)")
}

func get(baseURL, key string) {
	url := fmt.Sprintf("%s/v1/kv/%s", baseURL, key)
	resp, err := http.Get(url)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		fmt.Println("Key not found")
		os.Exit(1)
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fmt.Printf("Error: %s\n", string(body))
		os.Exit(1)
	}

	var result map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		fmt.Printf("Error decoding response: %v\n", err)
		os.Exit(1)
	}

	fmt.Println(result["value"])
}

func set(baseURL, key, value string) {
	url := fmt.Sprintf("%s/v1/kv/%s", baseURL, key)
	resp, err := http.Post(url, "text/plain", bytes.NewBufferString(value))
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTemporaryRedirect {
		leaderHint := resp.Header.Get("Leader-Hint")
		fmt.Printf("Not leader. Try leader node: %s\n", leaderHint)
		os.Exit(1)
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fmt.Printf("Error: %s\n", string(body))
		os.Exit(1)
	}

	fmt.Println("OK")
}

func delete(baseURL, key string) {
	url := fmt.Sprintf("%s/v1/kv/%s", baseURL, key)
	req, err := http.NewRequest("DELETE", url, nil)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTemporaryRedirect {
		leaderHint := resp.Header.Get("Leader-Hint")
		fmt.Printf("Not leader. Try leader node: %s\n", leaderHint)
		os.Exit(1)
	}

	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		fmt.Printf("Error: %s\n", string(body))
		os.Exit(1)
	}

	fmt.Println("OK")
}

func status(baseURL string) {
	url := fmt.Sprintf("%s/v1/status", baseURL)
	resp, err := http.Get(url)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fmt.Printf("Error: %s\n", string(body))
		os.Exit(1)
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		fmt.Printf("Error decoding response: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Node ID:      %v\n", result["node_id"])
	fmt.Printf("State:        %v\n", result["state"])
	fmt.Printf("Term:         %v\n", result["term"])
	fmt.Printf("Leader ID:    %v\n", result["leader_id"])
	fmt.Printf("Commit Index: %v\n", result["commit_index"])
}

// Made with Bob
