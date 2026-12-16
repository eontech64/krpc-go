package krpcgo

import (
	"context"
	"net"
	"testing"

	"github.com/atburke/krpc-go/types"
	"github.com/stretchr/testify/require"
)

// TestProtocolV2 runs the client against a fake server that checks the
// handshake, answers two concurrent calls in reverse order with a stream
// update in between, then disconnects.
func TestProtocolV2(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		msg, err := receiveMessage(conn)
		if err != nil || msg.GetConnectionRequest().GetProtocolVersion() != ProtocolVersion {
			return
		}
		sendMessage(conn, &types.Message{Content: &types.Message_ConnectionResponse{
			ConnectionResponse: &types.ConnectionResponse{Status: types.ConnectionResponse_OK, ProtocolVersion: ProtocolVersion},
		}})
		var reqs []*types.Request
		for len(reqs) < 2 {
			msg, err := receiveMessage(conn)
			if err != nil {
				return
			}
			reqs = append(reqs, msg.GetRequest())
		}
		sendMessage(conn, &types.Message{Content: &types.Message_StreamUpdate{
			StreamUpdate: &types.StreamUpdate{Results: []*types.StreamResult{
				{Id: 7, Result: &types.ProcedureResult{Value: []byte("tick")}},
			}},
		}})
		for i := len(reqs) - 1; i >= 0; i-- {
			sendMessage(conn, &types.Message{Content: &types.Message_Response{Response: &types.Response{
				Id:      reqs[i].Id,
				Results: []*types.ProcedureResult{{Value: []byte(reqs[i].Calls[0].Procedure)}},
			}}})
		}
		sendMessage(conn, &types.Message{Content: &types.Message_Disconnect{
			Disconnect: &types.Disconnect{Reason: types.Disconnect_SERVER_STOPPED},
		}})
	}()

	_, port, _ := net.SplitHostPort(ln.Addr().String())
	c := NewKRPCClient(KRPCClientConfig{Host: "127.0.0.1", RPCPort: port})
	require.NoError(t, c.Connect(context.Background()))

	results := make(chan string, 2)
	for _, proc := range []string{"A", "B"} {
		go func(proc string) {
			r, err := c.Call(&types.ProcedureCall{Service: "S", Procedure: proc})
			if err != nil {
				results <- "error: " + err.Error()
				return
			}
			results <- proc + "=" + string(r.Value)
		}(proc)
	}
	got := map[string]bool{<-results: true, <-results: true}
	require.Equal(t, map[string]bool{"A=A": true, "B=B": true}, got)

	// After the server disconnects, calls fail instead of hanging.
	<-c.closed
	_, err = c.Call(&types.ProcedureCall{Service: "S", Procedure: "C"})
	require.ErrorContains(t, err, "SERVER_STOPPED")
}
