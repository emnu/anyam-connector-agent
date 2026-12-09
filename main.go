package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const agentVersion = "0.1.0"

// ControlMessage holds commands exchanged with anyam-tunnel-server.
type ControlMessage struct {
	Action   string `json:"action"` // "connect", "connected", "close", "error"
	StreamID string `json:"stream_id"`
	Host     string `json:"host,omitempty"`
	Port     int    `json:"port,omitempty"`
	Message  string `json:"message,omitempty"`
}

type AgentClient struct {
	ServerURL string
	Token     string

	ws           *websocket.Conn
	writeMutex   sync.Mutex
	streams      map[string]net.Conn
	streamsMutex sync.RWMutex
}

func NewAgentClient(serverURL, token string) *AgentClient {
	return &AgentClient{
		ServerURL: strings.TrimSpace(serverURL),
		Token:     strings.TrimSpace(token),
		streams:   make(map[string]net.Conn),
	}
}

func (ac *AgentClient) WriteText(msg ControlMessage) error {
	ac.writeMutex.Lock()
	defer ac.writeMutex.Unlock()
	if ac.ws == nil {
		return fmt.Errorf("websocket connection closed")
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return ac.ws.WriteMessage(websocket.TextMessage, payload)
}

func (ac *AgentClient) WriteBinary(streamID string, data []byte) error {
	ac.writeMutex.Lock()
	defer ac.writeMutex.Unlock()
	if ac.ws == nil {
		return fmt.Errorf("websocket connection closed")
	}

	parsedUUID, err := uuid.Parse(streamID)
	if err != nil {
		return err
	}
	uuidBytes, err := parsedUUID.MarshalBinary()
	if err != nil {
		return err
	}

	frame := append(uuidBytes, data...)
	return ac.ws.WriteMessage(websocket.BinaryMessage, frame)
}

func (ac *AgentClient) CloseAllStreams() {
	ac.streamsMutex.Lock()
	defer ac.streamsMutex.Unlock()
	for id, conn := range ac.streams {
		_ = conn.Close()
		delete(ac.streams, id)
	}
}

func main() {
	serverURL := flag.String("server", "", "Anyam Tunnel WebSocket URL (e.g. ws://dev.anyam.localhost/_tunnel)")
	gatewayURL := flag.String("gateway-url", "", "Alias for --server")
	token := flag.String("token", "", "Anyam Private Gateway token (anyam_gw_...)")
	flag.Parse()

	targetURL := strings.TrimSpace(*serverURL)
	if targetURL == "" {
		targetURL = strings.TrimSpace(*gatewayURL)
	}
	if targetURL == "" {
		if envURL := os.Getenv("ANYAM_TUNNEL_URL"); envURL != "" {
			targetURL = envURL
		} else if envURL := os.Getenv("GATEWAY_URL"); envURL != "" {
			targetURL = envURL
		}
	}

	gwToken := strings.TrimSpace(*token)
	if gwToken == "" {
		if envTok := os.Getenv("ANYAM_GATEWAY_TOKEN"); envTok != "" {
			gwToken = envTok
		} else if envTok := os.Getenv("TOKEN"); envTok != "" {
			gwToken = envTok
		}
	}

	if targetURL == "" || gwToken == "" {
		log.Fatal("Error: Both --server (or ANYAM_TUNNEL_URL) and --token (or ANYAM_GATEWAY_TOKEN) are required.")
	}

	client := NewAgentClient(targetURL, gwToken)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Println("Shutting down Anyam Connector Agent and closing all open streams...")
		client.CloseAllStreams()
		os.Exit(0)
	}()

	client.Start()
}

func (ac *AgentClient) Start() {
	u, err := url.Parse(ac.ServerURL)
	if err != nil {
		log.Fatalf("Invalid server URL: %v", err)
	}

	q := u.Query()
	q.Set("token", ac.Token)
	u.RawQuery = q.Encode()

	headers := http.Header{}
	headers.Set("X-Agent-Version", agentVersion)

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	backoff := 2 * time.Second
	maxBackoff := 60 * time.Second

	for {
		log.Printf("Connecting to Anyam Tunnel Server: %s...", ac.ServerURL)
		ws, _, err := dialer.Dial(u.String(), headers)
		if err != nil {
			log.Printf("Dial connection failed: %v. Retrying in %v...", err, backoff)
			time.Sleep(backoff)
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		backoff = 2 * time.Second
		ac.ws = ws
		log.Println("Connected to Anyam Tunnel Server.")

		ac.runReadLoop()
	}
}

func (ac *AgentClient) runReadLoop() {
	defer func() {
		if ac.ws != nil {
			_ = ac.ws.Close()
			ac.ws = nil
		}
		ac.CloseAllStreams()
		log.Println("WebSocket connection closed. Reconnecting...")
	}()

	for {
		messageType, payload, err := ac.ws.ReadMessage()
		if err != nil {
			log.Printf("Error reading WebSocket frame: %v", err)
			return
		}

		if messageType == websocket.TextMessage {
			var cmd ControlMessage
			if err := json.Unmarshal(payload, &cmd); err != nil {
				log.Printf("Failed to decode text payload: %v", err)
				continue
			}

			switch cmd.Action {
			case "connect":
				go ac.handleConnect(cmd)
			case "close":
				ac.streamsMutex.Lock()
				if conn, exists := ac.streams[cmd.StreamID]; exists {
					_ = conn.Close()
					delete(ac.streams, cmd.StreamID)
					log.Printf("Closed stream %s by server command", cmd.StreamID)
				}
				ac.streamsMutex.Unlock()
			}
		} else if messageType == websocket.BinaryMessage {
			if len(payload) < 16 {
				log.Printf("Received invalid binary data frame (too short)")
				continue
			}

			streamUUID, err := uuid.FromBytes(payload[:16])
			if err != nil {
				log.Printf("Failed to extract UUID from binary frame: %v", err)
				continue
			}
			streamID := streamUUID.String()
			data := payload[16:]

			ac.streamsMutex.RLock()
			conn, exists := ac.streams[streamID]
			ac.streamsMutex.RUnlock()

			if exists {
				if _, err := conn.Write(data); err != nil {
					log.Printf("Failed to relay binary packet to local socket: %v", err)
					_ = ac.WriteText(ControlMessage{Action: "close", StreamID: streamID})
					ac.streamsMutex.Lock()
					_ = conn.Close()
					delete(ac.streams, streamID)
					ac.streamsMutex.Unlock()
				}
			}
		}
	}
}

func (ac *AgentClient) handleConnect(cmd ControlMessage) {
	targetAddr := fmt.Sprintf("%s:%d", cmd.Host, cmd.Port)
	log.Printf("Received connect request for stream %s -> %s", cmd.StreamID, targetAddr)

	localConn, err := net.DialTimeout("tcp", targetAddr, 5*time.Second)
	if err != nil {
		log.Printf("Failed to connect to %s: %v", targetAddr, err)
		_ = ac.WriteText(ControlMessage{
			Action:   "error",
			StreamID: cmd.StreamID,
			Message:  fmt.Sprintf("Failed to connect to local destination: %v", err),
		})
		return
	}

	ac.streamsMutex.Lock()
	ac.streams[cmd.StreamID] = localConn
	ac.streamsMutex.Unlock()

	if err := ac.WriteText(ControlMessage{
		Action:   "connected",
		StreamID: cmd.StreamID,
	}); err != nil {
		log.Printf("Failed to notify server of connection state: %v", err)
		_ = localConn.Close()
		ac.streamsMutex.Lock()
		delete(ac.streams, cmd.StreamID)
		ac.streamsMutex.Unlock()
		return
	}

	log.Printf("Stream %s connected to %s", cmd.StreamID, targetAddr)

	buf := make([]byte, 32*1024)
	defer func() {
		_ = localConn.Close()
		ac.streamsMutex.Lock()
		delete(ac.streams, cmd.StreamID)
		ac.streamsMutex.Unlock()
		_ = ac.WriteText(ControlMessage{Action: "close", StreamID: cmd.StreamID})
		log.Printf("Stream %s disconnected", cmd.StreamID)
	}()

	for {
		n, err := localConn.Read(buf)
		if n > 0 {
			if errWrite := ac.WriteBinary(cmd.StreamID, buf[:n]); errWrite != nil {
				log.Printf("Failed to send binary chunk for stream %s: %v", cmd.StreamID, errWrite)
				break
			}
		}
		if err != nil {
			break
		}
	}
}
