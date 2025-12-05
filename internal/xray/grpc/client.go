package grpc

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// XrayClient represents a gRPC client connection to Xray-core
type XrayClient struct {
	conn           *grpc.ClientConn
	handlerService HandlerServiceClient
	statsService   StatsServiceClient
	address        string
	ctx            context.Context
	closeOnce      sync.Once
	closeErr       error
}

// Config holds the configuration for the gRPC client
type Config struct {
	// Address is the gRPC server address (e.g., "127.0.0.1:10085")
	Address string
}

// NewXrayClient creates a new gRPC client connection to Xray-core2
// ctx should be the application context for graceful shutdown handling
func NewXrayClient(ctx context.Context, cfg Config) (*XrayClient, error) {
	if cfg.Address == "" {
		return nil, fmt.Errorf("gRPC server address is required")
	}

	// Create gRPC connection with insecure credentials (local connection)
	conn, err := grpc.NewClient(
		cfg.Address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to gRPC server: %w", err)
	}

	client := &XrayClient{
		conn:    conn,
		address: cfg.Address,
		ctx:     ctx,
	}

	// Initialize service clients
	client.handlerService = NewHandlerServiceClient(conn)
	client.statsService = NewStatsServiceClient(conn)

	// Start a goroutine to monitor context and close connection on cancellation
	go func() {
		<-ctx.Done()
		// Context cancelled - close the connection gracefully
		_ = client.Close()
	}()

	return client, nil
}

// Close closes the gRPC connection gracefully
// This method is thread-safe and can be called multiple times
func (c *XrayClient) Close() error {
	c.closeOnce.Do(func() {
		if c.conn != nil {
			c.closeErr = c.conn.Close()
		}
	})
	return c.closeErr
}

// HandlerService returns the handler service client for managing inbounds and users
func (c *XrayClient) HandlerService() HandlerServiceClient {
	return c.handlerService
}

// StatsService returns the stats service client for querying statistics
func (c *XrayClient) StatsService() StatsServiceClient {
	return c.statsService
}

// Context returns the client's context for use in operations
func (c *XrayClient) Context() context.Context {
	return c.ctx
}
