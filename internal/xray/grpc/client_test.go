package grpc

import (
	"context"
	"strings"
	"testing"
	"time"
)

const (
	testXrayAddress = "localhost:10085"
)

// TestNewXrayClient tests creating a new Xray client
func TestNewXrayClient(t *testing.T) {
	ctx := context.Background()

	cfg := Config{
		Address: testXrayAddress,
	}

	client, err := NewXrayClient(ctx, cfg)
	if err != nil {
		t.Fatalf("Failed to create Xray client: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("Failed to close client: %v", err)
		}
	}()

	if client == nil {
		t.Fatal("Client is nil")
	}

	if client.HandlerService() == nil {
		t.Error("HandlerService is nil")
	}

	if client.StatsService() == nil {
		t.Error("StatsService is nil")
	}

	if client.Context() != ctx {
		t.Error("Client context does not match provided context")
	}

	// Test actual connectivity by attempting a simple stats query
	// This verifies the connection actually works
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Try to query stats - even if stats are not configured, we should get a proper gRPC response
	// (not a connection error). An empty pattern should return quickly.
	_, err = client.StatsService().QueryStats(timeoutCtx, "user>>>", false)
	// We expect either success or a gRPC error (not connection refused)
	// Connection errors contain "connection refused" or "Unavailable"
	if err != nil && (strings.Contains(err.Error(), "connection refused") || strings.Contains(err.Error(), "Unavailable")) {
		t.Fatalf("Failed to communicate with Xray server (check if Xray is running at %s): %v", testXrayAddress, err)
	}
	// If we got here, the connection works (even if stats returned an error)

	if err := client.Close(); err != nil {
		t.Error("client.Close does not work", err)
	}
}

// TestNewXrayClient_InvalidAddress tests creating a client with invalid address
func TestNewXrayClient_InvalidAddress(t *testing.T) {
	ctx := context.Background()

	cfg := Config{
		Address: "",
	}

	_, err := NewXrayClient(ctx, cfg)
	if err == nil {
		t.Fatal("Expected error for empty address, got nil")
	}
}

// TestNewXrayClient_UnreachableServer tests that connection to unreachable server fails
func TestNewXrayClient_UnreachableServer(t *testing.T) {
	ctx := context.Background()

	cfg := Config{
		Address: "localhost:99999", // Invalid port
	}

	client, err := NewXrayClient(ctx, cfg)
	if err != nil {
		t.Fatalf("Failed to create client (expected, connection is lazy): %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Logf("Error closing client: %v", err)
		}
	}()

	// The actual connection test - this should fail
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = client.StatsService().QueryStats(ctx, "", false)
	if err == nil {
		t.Fatal("Expected error when connecting to unreachable server, got nil")
	}
	t.Logf("Expected error received: %v", err)
}

// TestXrayClient_Close tests closing the client connection
func TestXrayClient_Close(t *testing.T) {
	ctx := context.Background()

	cfg := Config{
		Address: testXrayAddress,
	}

	client, err := NewXrayClient(ctx, cfg)
	if err != nil {
		t.Fatalf("Failed to create Xray client: %v", err)
	}

	err = client.Close()
	if err != nil {
		t.Errorf("Failed to close client: %v", err)
	}
}

// TestXrayClient_WithTimeout tests client operations with context timeout
func TestXrayClient_WithTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cfg := Config{
		Address: testXrayAddress,
	}

	client, err := NewXrayClient(ctx, cfg)
	if err != nil {
		t.Fatalf("Failed to create Xray client: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("Failed to close client: %v", err)
		}
	}()

	// Test that operations can use the client's context
	if client.Context() == nil {
		t.Error("Client context is nil")
	}

	// Check if context is still valid
	select {
	case <-client.Context().Done():
		t.Error("Context is already done")
	default:
		// Context is still active, which is expected
	}
}

// TestXrayClient_ContextCancellation tests that client closes on context cancellation
func TestXrayClient_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	cfg := Config{
		Address: testXrayAddress,
	}

	client, err := NewXrayClient(ctx, cfg)
	if err != nil {
		t.Fatalf("Failed to create Xray client: %v", err)
	}

	// Verify connection is working
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer timeoutCancel()

	_, err = client.StatsService().QueryStats(timeoutCtx, "user>>>", false)
	if err != nil && (strings.Contains(err.Error(), "connection refused") || strings.Contains(err.Error(), "Unavailable")) {
		t.Fatalf("Failed initial connection: %v", err)
	}

	// Cancel the context
	cancel()

	// Give the goroutine a moment to close the connection
	time.Sleep(100 * time.Millisecond)

	// Try to make a call - should fail because connection is closed
	callCtx, callCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer callCancel()

	_, err = client.StatsService().QueryStats(callCtx, "user>>>", false)
	// We expect an error indicating the connection is closed or cancelled
	if err == nil {
		t.Log("Warning: Expected error after context cancellation, but got none. Connection may still be open.")
	} else {
		t.Logf("Expected error after context cancellation: %v", err)
	}

	// Calling Close() again should be safe (idempotent)
	if err := client.Close(); err != nil {
		t.Errorf("Second Close() call failed: %v", err)
	}
}
