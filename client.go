package krpcgo

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/atburke/krpc-go/types"
	"github.com/golang/protobuf/proto"
	"github.com/ztrue/tracerr"
)

// ProtocolVersion is the kRPC protocol version this client speaks (kRPC 0.8+).
const ProtocolVersion = 2

// KRPCClient is a client for a kRPC server. Requests, responses and stream
// updates all travel over a single connection (protocol version 2).
type KRPCClient struct {
	KRPCClientConfig
	conn net.Conn
	*StreamClient
	clientIdentifier [16]byte

	writeMu sync.Mutex
	nextID  atomic.Uint64

	pendingMu sync.Mutex
	pending   map[uint64]chan *types.Response
	closed    chan struct{}
	closeErr  error
}

// KRPCClientConfig is the config for a kRPC client.
type KRPCClientConfig struct {
	// Host is the kRPC server host. Defaults to "localhost".
	Host string
	// RPCPort is the kRPC server port. Defaults to "50000".
	RPCPort string
	// ClientName is the client name sent to the kRPC server. Defaults to "krpc-go".
	ClientName string
}

// SetDefaults sets the config defaults.
func (cfg *KRPCClientConfig) SetDefaults() {
	if cfg.Host == "" {
		cfg.Host = "localhost"
	}
	if cfg.RPCPort == "" {
		cfg.RPCPort = "50000"
	}
	if cfg.ClientName == "" {
		cfg.ClientName = "krpc-go"
	}
}

// NewKRPCClient creates a new client.
func NewKRPCClient(cfg KRPCClientConfig) *KRPCClient {
	cfg.SetDefaults()
	return &KRPCClient{
		KRPCClientConfig: cfg,
	}
}

// DefaultKRPCClient creates a new kRPC client with all default parameters.
// Equivalent to `NewKRPCClient(KRPCClientConfig{})`.
func DefaultKRPCClient() *KRPCClient {
	return NewKRPCClient(KRPCClientConfig{})
}

// Connect connects to a kRPC server and performs the connection handshake.
func (c *KRPCClient) Connect(ctx context.Context) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(c.Host, c.RPCPort))
	if err != nil {
		return tracerr.Wrap(err)
	}

	err = sendMessage(conn, &types.Message{Content: &types.Message_ConnectionRequest{
		ConnectionRequest: &types.ConnectionRequest{
			ClientName:      c.ClientName,
			ProtocolVersion: ProtocolVersion,
		},
	}})
	if err != nil {
		conn.Close()
		return tracerr.Wrap(err)
	}
	msg, err := receiveMessage(conn)
	if err != nil {
		conn.Close()
		return tracerr.Wrap(err)
	}
	resp := msg.GetConnectionResponse()
	if resp == nil {
		conn.Close()
		return tracerr.Errorf("expected a connection response, got %T", msg.Content)
	}
	if resp.Status != types.ConnectionResponse_OK {
		conn.Close()
		return tracerr.Errorf("connection refused (%v): %v", resp.Status, resp.Message)
	}

	c.conn = conn
	copy(c.clientIdentifier[:], resp.ClientIdentifier)
	c.StreamClient = NewStreamClient()
	c.pending = make(map[uint64]chan *types.Response)
	c.closed = make(chan struct{})
	go c.readLoop()
	return nil
}

// readLoop dispatches every incoming message until the connection ends.
func (c *KRPCClient) readLoop() {
	var err error
	for {
		var msg *types.Message
		msg, err = receiveMessage(c.conn)
		if err != nil {
			break
		}
		switch content := msg.Content.(type) {
		case *types.Message_Response:
			c.pendingMu.Lock()
			ch, ok := c.pending[content.Response.Id]
			delete(c.pending, content.Response.Id)
			c.pendingMu.Unlock()
			if ok {
				ch <- content.Response
			}
		case *types.Message_StreamUpdate:
			for _, result := range content.StreamUpdate.Results {
				c.WriteToStream(result.Id, result.Result.GetValue())
			}
		case *types.Message_Disconnect:
			err = tracerr.Errorf("server disconnected (%v): %v",
				content.Disconnect.Reason, content.Disconnect.Message)
		}
		if err != nil {
			break
		}
	}
	c.pendingMu.Lock()
	c.closeErr = err
	close(c.closed)
	c.pendingMu.Unlock()
	c.conn.Close()
}

// Close closes the client.
func (c *KRPCClient) Close() error {
	if c.conn == nil {
		return nil
	}
	// Best effort: tell the server why we are leaving.
	c.writeMu.Lock()
	sendMessage(c.conn, &types.Message{Content: &types.Message_Disconnect{
		Disconnect: &types.Disconnect{Reason: types.Disconnect_CLOSED},
	}})
	c.writeMu.Unlock()
	return tracerr.Wrap(c.conn.Close())
}

// sendMessage writes a length-prefixed Message to a writer.
func sendMessage(w io.Writer, msg *types.Message) error {
	data, err := proto.Marshal(msg)
	if err != nil {
		return tracerr.Wrap(err)
	}
	buf := append(proto.EncodeVarint(uint64(len(data))), data...)
	_, err = w.Write(buf)
	return tracerr.Wrap(err)
}

// receiveMessage reads a length-prefixed Message from a reader.
func receiveMessage(r io.Reader) (*types.Message, error) {
	length, err := readMessageLength(r)
	if err != nil {
		return nil, tracerr.Wrap(err)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, tracerr.Wrap(err)
	}
	var msg types.Message
	if err := proto.Unmarshal(data, &msg); err != nil {
		return nil, tracerr.Wrap(err)
	}
	return &msg, nil
}

// readMessageLength attempts to read the varint-encoded length of
// a message
func readMessageLength(r io.Reader) (uint64, error) {
	var rawLength []byte
	b := make([]byte, 1)
	for len(rawLength) < 10 {
		if _, err := io.ReadFull(r, b); err != nil {
			return 0, tracerr.Wrap(err)
		}
		rawLength = append(rawLength, b[0])
		if b[0] < 0x80 {
			length, _ := proto.DecodeVarint(rawLength)
			return length, nil
		}
	}
	return 0, tracerr.Errorf("Message does not appear to start with length: %v", rawLength)
}

// CallMultiple performs a batch of procedure calls to the rpc server.
func (c *KRPCClient) CallMultiple(calls []*types.ProcedureCall) ([]*types.ProcedureResult, error) {
	if c == nil || c.conn == nil {
		return nil, tracerr.Errorf("kRPC client is not connected")
	}
	id := c.nextID.Add(1)
	ch := make(chan *types.Response, 1)

	c.pendingMu.Lock()
	select {
	case <-c.closed:
		c.pendingMu.Unlock()
		return nil, tracerr.Errorf("kRPC connection closed: %v", c.closeErr)
	default:
	}
	c.pending[id] = ch
	c.pendingMu.Unlock()

	c.writeMu.Lock()
	err := sendMessage(c.conn, &types.Message{Content: &types.Message_Request{
		Request: &types.Request{Id: id, Calls: calls},
	}})
	c.writeMu.Unlock()
	if err != nil {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
		return nil, tracerr.Wrap(err)
	}

	var resp *types.Response
	select {
	case resp = <-ch:
	case <-c.closed:
		// The response may have arrived just before the connection closed.
		select {
		case resp = <-ch:
		default:
			return nil, tracerr.Errorf("kRPC connection closed: %v", c.closeErr)
		}
	}
	if resp.Error != nil {
		return nil, tracerr.Wrap(resp.Error)
	}
	return resp.Results, nil
}

// Call performs a remote procedure call.
func (c *KRPCClient) Call(call *types.ProcedureCall) (*types.ProcedureResult, error) {
	resp, err := c.CallMultiple([]*types.ProcedureCall{call})
	if err != nil {
		return nil, tracerr.Wrap(err)
	}
	r := resp[0]
	if r.Error != nil {
		return nil, tracerr.Wrap(r.Error)
	}
	return r, nil
}
