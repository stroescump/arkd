package explorer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// TestResetConnectionKeepsIdsUnique resets the subscribed connection and then
// the spare, as two dead sockets do when the device goes offline. A reused id
// made the first reset overwrite the spare, so the second reset deleted the
// connection that held the address and popAddress dereferenced nil.
func TestResetConnectionKeepsIdsUnique(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		},
	))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	pool, err := newConnectionPool(ctx, wsURL)
	require.NoError(t, err)

	// SubscribeForAddresses pushes the address, then adds a spare.
	subscribedId, err := pool.pushAddress("addr")
	require.NoError(t, err)
	require.NoError(t, pool.addConnection())

	subscribed := pool.connections[subscribedId]
	var spare *websocketConnection
	for id, conn := range pool.connections {
		if id != subscribedId {
			spare = conn
		}
	}
	require.NotNil(t, spare)

	// The subscribed connection drops first and gets its address back.
	require.NoError(t, pool.resetConnection(subscribed))
	require.Len(t, pool.connections, 2)

	// Then the spare drops. The address must keep its connection.
	require.NoError(t, pool.resetConnection(spare))
	conn, ok := pool.getConnectionForAddress("addr")
	require.True(t, ok)
	require.NotNil(t, conn)

	require.NotPanics(t, func() { pool.popAddress("addr") })
}

// TestResetConnectionSkipsDeadSpare checks that a reset moves the address to
// the connection it dials. Offline, the spare dies with the subscribed
// connection, and its reader still waits for cp.mu when the reset ends.
func TestResetConnectionSkipsDeadSpare(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		},
	))
	t.Cleanup(srv.Close)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	// pushAddress picks a free connection in map order, so one run can miss
	// the dead spare by luck.
	for range 30 {
		ctx, cancel := context.WithCancel(context.Background())
		pool, err := newConnectionPool(ctx, wsURL)
		require.NoError(t, err)
		subscribedId, err := pool.pushAddress("addr")
		require.NoError(t, err)
		require.NoError(t, pool.addConnection())

		subscribed := pool.connections[subscribedId]
		var spare *websocketConnection
		for id, conn := range pool.connections {
			if id != subscribedId {
				spare = conn
			}
		}
		require.NoError(t, spare.conn.NetConn().Close())
		require.NoError(t, subscribed.conn.NetConn().Close())

		require.NoError(t, pool.resetConnection(subscribed))
		conn, ok := pool.getConnectionForAddress("addr")
		require.True(t, ok)
		require.NotEqual(t, spare.id, conn.id)
		cancel()
	}
}
