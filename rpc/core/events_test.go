package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cfg "github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/log"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/types"
)

// recordingWSConn hands the context of every blocking write to the test.
type recordingWSConn struct {
	ctx    context.Context
	writes chan context.Context
}

var _ rpctypes.WSRPCConnection = (*recordingWSConn)(nil)

func (*recordingWSConn) GetRemoteAddr() string { return "test-client" }

func (c *recordingWSConn) WriteRPCResponse(ctx context.Context, _ rpctypes.RPCResponse) error {
	c.writes <- ctx
	return nil
}

func (*recordingWSConn) TryWriteRPCResponse(rpctypes.RPCResponse) bool { return true }

func (c *recordingWSConn) Context() context.Context { return c.ctx }

// Each event's write context must be released once the write returns, not when
// the subscription ends. Otherwise every event sent stays reachable until the
// client disconnects.
func TestSubscribeReleasesWriteContextPerEvent(t *testing.T) {
	eventBus := types.NewEventBus()
	require.NoError(t, eventBus.Start())
	t.Cleanup(func() { _ = eventBus.Stop() })

	env := &Environment{
		EventBus: eventBus,
		Logger:   log.TestingLogger(),
		Config:   *cfg.TestRPCConfig(),
	}
	conn := &recordingWSConn{ctx: context.Background(), writes: make(chan context.Context, 1)}

	_, err := env.Subscribe(&rpctypes.Context{
		JSONReq: &rpctypes.RPCRequest{ID: rpctypes.JSONRPCIntID(1)},
		WSConn:  conn,
	}, types.EventQueryValidatorSetUpdates.String())
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		require.NoError(t, eventBus.PublishEventValidatorSetUpdates(types.EventDataValidatorSetUpdates{}))

		var writeCtx context.Context
		select {
		case writeCtx = <-conn.writes:
		case <-time.After(5 * time.Second):
			t.Fatalf("event %d was not written", i)
		}

		// The subscription is still open. Waiting well under the 10s write
		// timeout tells a cancelled context from an expired one.
		select {
		case <-writeCtx.Done():
			require.ErrorIs(t, writeCtx.Err(), context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatalf("write context of event %d still held after the write returned", i)
		}
	}
}
