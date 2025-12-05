package grpc

import (
	"context"
	"strings"

	"github.com/xtls/xray-core/app/proxyman"
	handlerService "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy/vless"
	vlessInbound "github.com/xtls/xray-core/proxy/vless/inbound"
	"google.golang.org/grpc"
)

// HandlerServiceClient wraps the Xray-core HandlerService client
type HandlerServiceClient interface {
	// AddInbound Inbound operations
	AddInbound(ctx context.Context, inbound *handlerService.AddInboundRequest) error
	RemoveInbound(ctx context.Context, tag string) error

	// CreateVLESSInbound creates a VLESS inbound (high-level wrapper)
	CreateVLESSInbound(ctx context.Context, cfg InboundConfig) error

	// AddUser User operations (via AlterInbound)
	AddUser(ctx context.Context, req *handlerService.AlterInboundRequest) error
	RemoveUser(ctx context.Context, req *handlerService.AlterInboundRequest) error
}

type handlerServiceClient struct {
	client handlerService.HandlerServiceClient
}

// NewHandlerServiceClient creates a new handler service client
func NewHandlerServiceClient(conn *grpc.ClientConn) HandlerServiceClient {
	return &handlerServiceClient{
		client: handlerService.NewHandlerServiceClient(conn),
	}
}

// AddInbound creates a new inbound
func (h *handlerServiceClient) AddInbound(ctx context.Context, req *handlerService.AddInboundRequest) error {
	_, err := h.client.AddInbound(ctx, req)
	return err
}

// RemoveInbound removes an inbound by tag
func (h *handlerServiceClient) RemoveInbound(ctx context.Context, tag string) error {
	req := &handlerService.RemoveInboundRequest{
		Tag: tag,
	}
	_, err := h.client.RemoveInbound(ctx, req)
	return err
}

// AddUser adds a user to an inbound
func (h *handlerServiceClient) AddUser(ctx context.Context, req *handlerService.AlterInboundRequest) error {
	_, err := h.client.AlterInbound(ctx, req)
	return err
}

// RemoveUser removes a user from an inbound
func (h *handlerServiceClient) RemoveUser(ctx context.Context, req *handlerService.AlterInboundRequest) error {
	_, err := h.client.AlterInbound(ctx, req)
	return err
}

// InboundConfig represents the configuration for creating an inbound
type InboundConfig struct {
	Tag      string
	Port     uint32
	Protocol string // "vless"
	Network  string // "tcp" or "xhttp"
	Users    []UserConfig
}

// UserConfig represents a user configuration
type UserConfig struct {
	Email string
	UUID  string
	Flow  string // e.g., "xtls-rprx-vision"
	Level uint32
}

// CreateVLESSInbound creates a VLESS inbound with TCP or XHTTP transport
func (h *handlerServiceClient) CreateVLESSInbound(ctx context.Context, cfg InboundConfig) error {
	// Build user accounts
	var users []*protocol.User
	for _, u := range cfg.Users {
		// Remove hyphens from UUID as Xray expects UUIDs without hyphens
		uuid := strings.ReplaceAll(u.UUID, "-", "")

		account := &vless.Account{
			Id:   uuid,
			Flow: u.Flow,
		}

		users = append(users, &protocol.User{
			Email:   u.Email,
			Level:   u.Level,
			Account: serial.ToTypedMessage(account),
		})
	}

	// Create VLESS inbound config
	inboundConfig := &vlessInbound.Config{
		Clients:    users,
		Decryption: "none",
	}

	// Create receiver config (port settings)
	receiverConfig := &proxyman.ReceiverConfig{
		PortList: &net.PortList{
			Range: []*net.PortRange{
				{
					From: cfg.Port,
					To:   cfg.Port,
				},
			},
		},
	}

	req := &handlerService.AddInboundRequest{
		Inbound: &core.InboundHandlerConfig{
			Tag:              cfg.Tag,
			ReceiverSettings: serial.ToTypedMessage(receiverConfig),
			ProxySettings:    serial.ToTypedMessage(inboundConfig),
		},
	}

	return h.AddInbound(ctx, req)
}
