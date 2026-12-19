package conn

import (
	"bytes"
	"encoding/hex"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/cosmos/gogoproto/proto"
	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/protoio"
	tmp2p "github.com/cometbft/cometbft/proto/tendermint/p2p"
	"github.com/cometbft/cometbft/proto/tendermint/types"
)

const maxPingPongPacketSize = 1024 // bytes

func createTestMConnection(conn net.Conn) *MConnection {
	onReceive := func(chID byte, msgBytes []byte) {
	}
	onError := func(r any) {
	}
	c := createMConnectionWithCallbacks(conn, onReceive, onError)
	c.SetLogger(log.TestingLogger())
	return c
}

func createMConnectionWithCallbacks(
	conn net.Conn,
	onReceive func(chID byte, msgBytes []byte),
	onError func(r any),
) *MConnection {
	cfg := DefaultMConnConfig()
	cfg.PingInterval = 90 * time.Millisecond
	cfg.PongTimeout = 45 * time.Millisecond
	chDescs := []*ChannelDescriptor{{ID: 0x01, Priority: 1, SendQueueCapacity: 1}}
	c := NewMConnectionWithConfig(conn, chDescs, onReceive, onError, cfg)
	c.SetLogger(log.TestingLogger())
	return c
}

func TestMConnectionSendFlushStop(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	clientConn := createTestMConnection(client)
	err := clientConn.Start()
	require.Nil(t, err)
	defer clientConn.Stop() //nolint:errcheck // ignore for tests

	msg := []byte("abc")
	assert.True(t, clientConn.Send(0x01, msg))

	msgLength := 14

	// start the reader in a new routine, so we can flush
	errCh := make(chan error)
	go func() {
		msgB := make([]byte, msgLength)
		_, err := server.Read(msgB)
		if err != nil {
			t.Error(err)
			return
		}
		errCh <- err
	}()

	// stop the conn - it should flush all conns
	clientConn.FlushStop()

	timer := time.NewTimer(3 * time.Second)
	select {
	case <-errCh:
	case <-timer.C:
		t.Error("timed out waiting for msgs to be read")
	}
}

func TestMConnectionSend(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	mconn := createTestMConnection(client)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	msg := []byte("Ant-Man")
	assert.True(t, mconn.Send(0x01, msg))
	// Note: subsequent Send/TrySend calls could pass because we are reading from
	// the send queue in a separate goroutine.
	_, err = server.Read(make([]byte, len(msg)))
	if err != nil {
		t.Error(err)
	}
	assert.True(t, mconn.CanSend(0x01))

	msg = []byte("Spider-Man")
	assert.True(t, mconn.TrySend(0x01, msg))
	_, err = server.Read(make([]byte, len(msg)))
	if err != nil {
		t.Error(err)
	}

	assert.False(t, mconn.CanSend(0x05), "CanSend should return false because channel is unknown")
	assert.False(t, mconn.Send(0x05, []byte("Absorbing Man")), "Send should return false because channel is unknown")
}

func TestMConnectionReceive(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn1 := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn1.Start()
	require.Nil(t, err)
	defer mconn1.Stop() //nolint:errcheck // ignore for tests

	mconn2 := createTestMConnection(server)
	err = mconn2.Start()
	require.Nil(t, err)
	defer mconn2.Stop() //nolint:errcheck // ignore for tests

	msg := []byte("Cyclops")
	assert.True(t, mconn2.Send(0x01, msg))

	select {
	case receivedBytes := <-receivedCh:
		assert.Equal(t, msg, receivedBytes)
	case err := <-errorsCh:
		t.Fatalf("Expected %s, got %+v", msg, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Did not receive %s message in 500ms", msg)
	}
}

func TestMConnectionStatus(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	mconn := createTestMConnection(client)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	status := mconn.Status()
	assert.NotNil(t, status)
	assert.Zero(t, status.Channels[0].SendQueueSize)
}

func TestMConnectionPongTimeoutResultsInError(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	serverGotPing := make(chan struct{})
	go func() {
		// read ping
		var pkt tmp2p.Packet
		_, err := protoio.NewDelimitedReader(server, maxPingPongPacketSize).ReadMsg(&pkt)
		require.NoError(t, err)
		serverGotPing <- struct{}{}
	}()
	<-serverGotPing

	pongTimerExpired := mconn.config.PongTimeout + 200*time.Millisecond
	select {
	case msgBytes := <-receivedCh:
		t.Fatalf("Expected error, but got %v", msgBytes)
	case err := <-errorsCh:
		assert.NotNil(t, err)
	case <-time.After(pongTimerExpired):
		t.Fatalf("Expected to receive error after %v", pongTimerExpired)
	}
}

func TestMConnectionMultiplePongsInTheBeginning(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	// sending 3 pongs in a row (abuse)
	protoWriter := protoio.NewDelimitedWriter(server)

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
	require.NoError(t, err)

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
	require.NoError(t, err)

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
	require.NoError(t, err)

	serverGotPing := make(chan struct{})
	go func() {
		// read ping (one byte)
		var packet tmp2p.Packet
		_, err := protoio.NewDelimitedReader(server, maxPingPongPacketSize).ReadMsg(&packet)
		require.NoError(t, err)
		serverGotPing <- struct{}{}

		// respond with pong
		_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
		require.NoError(t, err)
	}()
	<-serverGotPing

	pongTimerExpired := mconn.config.PongTimeout + 20*time.Millisecond
	select {
	case msgBytes := <-receivedCh:
		t.Fatalf("Expected no data, but got %v", msgBytes)
	case err := <-errorsCh:
		t.Fatalf("Expected no error, but got %v", err)
	case <-time.After(pongTimerExpired):
		assert.True(t, mconn.IsRunning())
	}
}

func TestMConnectionMultiplePings(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	// sending 3 pings in a row (abuse)
	// see https://github.com/tendermint/tendermint/issues/1190
	protoReader := protoio.NewDelimitedReader(server, maxPingPongPacketSize)
	protoWriter := protoio.NewDelimitedWriter(server)
	var pkt tmp2p.Packet

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPing{}))
	require.NoError(t, err)

	_, err = protoReader.ReadMsg(&pkt)
	require.NoError(t, err)

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPing{}))
	require.NoError(t, err)

	_, err = protoReader.ReadMsg(&pkt)
	require.NoError(t, err)

	_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPing{}))
	require.NoError(t, err)

	_, err = protoReader.ReadMsg(&pkt)
	require.NoError(t, err)

	assert.True(t, mconn.IsRunning())
}

func TestMConnectionPingPongs(t *testing.T) {
	// check that we are not leaking any go-routines
	defer leaktest.CheckTimeout(t, 10*time.Second)()

	server, client := net.Pipe()

	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	serverGotPing := make(chan struct{})
	go func() {
		protoReader := protoio.NewDelimitedReader(server, maxPingPongPacketSize)
		protoWriter := protoio.NewDelimitedWriter(server)
		var pkt tmp2p.PacketPing

		// read ping
		_, err = protoReader.ReadMsg(&pkt)
		require.NoError(t, err)
		serverGotPing <- struct{}{}

		// respond with pong
		_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
		require.NoError(t, err)

		time.Sleep(mconn.config.PingInterval)

		// read ping
		_, err = protoReader.ReadMsg(&pkt)
		require.NoError(t, err)
		serverGotPing <- struct{}{}

		// respond with pong
		_, err = protoWriter.WriteMsg(mustWrapPacket(&tmp2p.PacketPong{}))
		require.NoError(t, err)
	}()
	<-serverGotPing
	<-serverGotPing

	pongTimerExpired := (mconn.config.PongTimeout + 20*time.Millisecond) * 2
	select {
	case msgBytes := <-receivedCh:
		t.Fatalf("Expected no data, but got %v", msgBytes)
	case err := <-errorsCh:
		t.Fatalf("Expected no error, but got %v", err)
	case <-time.After(2 * pongTimerExpired):
		assert.True(t, mconn.IsRunning())
	}
}

func TestMConnectionStopsAndReturnsError(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	receivedCh := make(chan []byte)
	errorsCh := make(chan any)
	onReceive := func(chID byte, msgBytes []byte) {
		receivedCh <- msgBytes
	}
	onError := func(r any) {
		errorsCh <- r
	}
	mconn := createMConnectionWithCallbacks(client, onReceive, onError)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	if err := client.Close(); err != nil {
		t.Error(err)
	}

	select {
	case receivedBytes := <-receivedCh:
		t.Fatalf("Expected error, got %v", receivedBytes)
	case err := <-errorsCh:
		assert.NotNil(t, err)
		assert.False(t, mconn.IsRunning())
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Did not receive error in 500ms")
	}
}

func newClientAndServerConnsForReadErrors(t *testing.T, chOnErr chan struct{}) (*MConnection, *MConnection) {
	server, client := NetPipe()

	onReceive := func(chID byte, msgBytes []byte) {}
	onError := func(r any) {}

	// create client conn with two channels
	chDescs := []*ChannelDescriptor{
		{ID: 0x01, Priority: 1, SendQueueCapacity: 1},
		{ID: 0x02, Priority: 1, SendQueueCapacity: 1},
	}
	mconnClient := NewMConnection(client, chDescs, onReceive, onError)
	mconnClient.SetLogger(log.TestingLogger().With("module", "client"))
	err := mconnClient.Start()
	require.Nil(t, err)

	// create server conn with 1 channel
	// it fires on chOnErr when there's an error
	serverLogger := log.TestingLogger().With("module", "server")
	onError = func(r any) {
		chOnErr <- struct{}{}
	}
	mconnServer := createMConnectionWithCallbacks(server, onReceive, onError)
	mconnServer.SetLogger(serverLogger)
	err = mconnServer.Start()
	require.Nil(t, err)
	return mconnClient, mconnServer
}

func expectSend(ch chan struct{}) bool {
	after := time.After(time.Second * 5)
	select {
	case <-ch:
		return true
	case <-after:
		return false
	}
}

func TestMConnectionReadErrorBadEncoding(t *testing.T) {
	chOnErr := make(chan struct{})
	mconnClient, mconnServer := newClientAndServerConnsForReadErrors(t, chOnErr)

	client := mconnClient.conn

	// Write it.
	_, err := client.Write([]byte{1, 2, 3, 4, 5})
	require.NoError(t, err)
	assert.True(t, expectSend(chOnErr), "badly encoded msgPacket")

	t.Cleanup(func() {
		if err := mconnClient.Stop(); err != nil {
			t.Log(err)
		}
	})

	t.Cleanup(func() {
		if err := mconnServer.Stop(); err != nil {
			t.Log(err)
		}
	})
}

func TestMConnectionReadErrorUnknownChannel(t *testing.T) {
	chOnErr := make(chan struct{})
	mconnClient, mconnServer := newClientAndServerConnsForReadErrors(t, chOnErr)

	msg := []byte("Ant-Man")

	// fail to send msg on channel unknown by client
	assert.False(t, mconnClient.Send(0x03, msg))

	// send msg on channel unknown by the server.
	// should cause an error
	assert.True(t, mconnClient.Send(0x02, msg))
	assert.True(t, expectSend(chOnErr), "unknown channel")

	t.Cleanup(func() {
		if err := mconnClient.Stop(); err != nil {
			t.Log(err)
		}
	})

	t.Cleanup(func() {
		if err := mconnServer.Stop(); err != nil {
			t.Log(err)
		}
	})
}

func TestMConnectionReadErrorLongMessage(t *testing.T) {
	chOnErr := make(chan struct{})
	chOnRcv := make(chan struct{})

	mconnClient, mconnServer := newClientAndServerConnsForReadErrors(t, chOnErr)
	defer mconnClient.Stop() //nolint:errcheck // ignore for tests
	defer mconnServer.Stop() //nolint:errcheck // ignore for tests

	mconnServer.onReceive = func(chID byte, msgBytes []byte) {
		chOnRcv <- struct{}{}
	}

	client := mconnClient.conn
	protoWriter := protoio.NewDelimitedWriter(client)

	// send msg thats just right
	packet := tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       true,
		Data:      make([]byte, mconnClient.config.MaxPacketMsgPayloadSize),
	}

	_, err := protoWriter.WriteMsg(mustWrapPacket(&packet))
	require.NoError(t, err)
	assert.True(t, expectSend(chOnRcv), "msg just right")

	// send msg thats too long
	packet = tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       true,
		Data:      make([]byte, mconnClient.config.MaxPacketMsgPayloadSize+100),
	}

	_, err = protoWriter.WriteMsg(mustWrapPacket(&packet))
	require.Error(t, err)
	assert.True(t, expectSend(chOnErr), "msg too long")
}

func TestMConnectionReadErrorUnknownMsgType(t *testing.T) {
	chOnErr := make(chan struct{})
	mconnClient, mconnServer := newClientAndServerConnsForReadErrors(t, chOnErr)
	defer mconnClient.Stop() //nolint:errcheck // ignore for tests
	defer mconnServer.Stop() //nolint:errcheck // ignore for tests

	// send msg with unknown msg type
	_, err := protoio.NewDelimitedWriter(mconnClient.conn).WriteMsg(&types.Header{ChainID: "x"})
	require.NoError(t, err)
	assert.True(t, expectSend(chOnErr), "unknown msg type")
}

func TestMConnectionTrySend(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	mconn := createTestMConnection(client)
	err := mconn.Start()
	require.Nil(t, err)
	defer mconn.Stop() //nolint:errcheck // ignore for tests

	msg := []byte("Semicolon-Woman")
	resultCh := make(chan string, 2)
	assert.True(t, mconn.TrySend(0x01, msg))
	_, err = server.Read(make([]byte, len(msg)))
	require.NoError(t, err)
	assert.True(t, mconn.CanSend(0x01))
	assert.True(t, mconn.TrySend(0x01, msg))
	assert.False(t, mconn.CanSend(0x01))
	go func() {
		mconn.TrySend(0x01, msg)
		resultCh <- "TrySend"
	}()
	assert.False(t, mconn.CanSend(0x01))
	assert.False(t, mconn.TrySend(0x01, msg))
	assert.Equal(t, "TrySend", <-resultCh)
}

func TestChannelCanSendUsesChannelCapacity(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	// The connection is never started, so no send routine drains the queues
	// and the queue sizes below are exact.
	chDescs := []*ChannelDescriptor{
		{ID: 0x01, Priority: 1, SendQueueCapacity: 3},
		{ID: 0x02, Priority: 1}, // default capacity
	}
	mconn := NewMConnection(client, chDescs, func(byte, []byte) {}, func(interface{}) {})
	msg := []byte("x")

	ch := mconn.channelsIdx[0x01]
	for i := 0; i < 3; i++ {
		require.True(t, ch.canSend(), "message %d", i)
		require.True(t, ch.trySendBytes(msg), "message %d", i)
	}
	require.False(t, ch.canSend(), "canSend must track the channel's SendQueueCapacity, not the default of 1")
	require.False(t, ch.trySendBytes(msg))

	chDefault := mconn.channelsIdx[0x02]
	require.True(t, chDefault.canSend())
	require.True(t, chDefault.trySendBytes(msg))
	require.False(t, chDefault.canSend())
	require.False(t, chDefault.trySendBytes(msg))
}

//nolint:lll //ignore line length for tests
func TestConnVectors(t *testing.T) {
	testCases := []struct {
		testName string
		msg      proto.Message
		expBytes string
	}{
		{"PacketPing", &tmp2p.PacketPing{}, "0a00"},
		{"PacketPong", &tmp2p.PacketPong{}, "1200"},
		{"PacketMsg", &tmp2p.PacketMsg{ChannelID: 1, EOF: false, Data: []byte("data transmitted over the wire")}, "1a2208011a1e64617461207472616e736d6974746564206f766572207468652077697265"},
	}

	for _, tc := range testCases {

		pm := mustWrapPacket(tc.msg)
		bz, err := pm.Marshal()
		require.NoError(t, err, tc.testName)

		require.Equal(t, tc.expBytes, hex.EncodeToString(bz), tc.testName)
	}
}

func TestMConnectionChannelOverflow(t *testing.T) {
	chOnErr := make(chan struct{})
	chOnRcv := make(chan struct{})

	mconnClient, mconnServer := newClientAndServerConnsForReadErrors(t, chOnErr)
	t.Cleanup(stopAll(t, mconnClient, mconnServer))

	mconnServer.onReceive = func(chID byte, msgBytes []byte) {
		chOnRcv <- struct{}{}
	}

	client := mconnClient.conn
	protoWriter := protoio.NewDelimitedWriter(client)

	packet := tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       true,
		Data:      []byte(`42`),
	}
	_, err := protoWriter.WriteMsg(mustWrapPacket(&packet))
	require.NoError(t, err)
	assert.True(t, expectSend(chOnRcv))

	packet.ChannelID = int32(1025)
	_, err = protoWriter.WriteMsg(mustWrapPacket(&packet))
	require.NoError(t, err)
	assert.False(t, expectSend(chOnRcv))
}

func TestRecvPacketMsgRejectsEmptyNonEOF(t *testing.T) {
	b := NewRecvBudget(1 << 20)
	ch := testRecvChannelBudgetID(t, 0x00, 32, 1<<20, b, 1024, nil)
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0, EOF: false})
	require.Error(t, err)
	require.Equal(t, 0, ch.recvAccounted)
	require.Equal(t, int64(0), b.Used())
}

func TestRecvPacketMsgShrinksAfterDelivery(t *testing.T) {
	b := NewRecvBudget(1 << 20)
	ch := testRecvChannelBudget(t, 32, 1<<20, b, 1024, nil)
	payload := bytes.Repeat([]byte("a"), 1<<20)
	msg, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: payload})
	require.NoError(t, err)
	require.Equal(t, payload, msg)
	require.LessOrEqual(t, cap(ch.recving), 32)
	require.Zero(t, len(ch.recving))
	require.Equal(t, cap(msg), ch.recvAccounted)
	ch.releaseRecvAccounted()
	require.Equal(t, int64(0), b.Used())
}

// A message that fits the channel's own buffer leaves that buffer in place.
// Only a buffer that grew is given back.
func TestRecvPacketMsgKeepsUngrownBuffer(t *testing.T) {
	const bufCap = 4096
	b := NewRecvBudget(1 << 20)
	ch := testRecvChannelBudget(t, bufCap, 1<<20, b, 1024, nil)
	own := &ch.recving[:1][0]

	small := bytes.Repeat([]byte("a"), 200)
	for i := 0; i < 3; i++ {
		msg, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: small})
		require.NoError(t, err)
		require.Equal(t, small, msg)
		require.Zero(t, len(ch.recving))
		require.Equal(t, bufCap, cap(ch.recving))
		require.Same(t, own, &ch.recving[:1][0], "an ungrown buffer must be reused")
		ch.releaseRecvAccounted()
		require.Equal(t, int64(0), b.Used())
	}

	// A message that outgrows the buffer takes the grown array with it.
	large := bytes.Repeat([]byte("b"), 2*bufCap)
	msg, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: large})
	require.NoError(t, err)
	require.Equal(t, large, msg)
	require.Equal(t, bufCap, cap(ch.recving))
	require.NotSame(t, &msg[0], &ch.recving[:1][0])
	ch.releaseRecvAccounted()
	require.Equal(t, int64(0), b.Used())

	// The next small message does not touch the delivered large one.
	_, err = ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: small})
	require.NoError(t, err)
	require.Equal(t, large, msg)
}

func TestReserveChargesCapacity(t *testing.T) {
	b := NewRecvBudget(1 << 20)
	ch := testRecvChannelBudget(t, 32, 1<<20, b, 0, nil)
	payload := bytes.Repeat([]byte("a"), 50)
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: payload})
	require.NoError(t, err)
	require.Equal(t, 50, len(ch.recving))
	require.Equal(t, 64, cap(ch.recving))
	require.Equal(t, 64, ch.recvAccounted)
	require.Equal(t, int64(64), b.Used())
}

func TestRecvBudgetsAreIndependent(t *testing.T) {
	a := NewRecvBudget(1 << 20)
	b := NewRecvBudget(1 << 20)
	ca := testRecvChannelBudget(t, 32, 1<<20, a, 0, nil)
	cb := testRecvChannelBudget(t, 32, 1<<20, b, 0, nil)
	payload := bytes.Repeat([]byte("a"), 1000)
	_, err := ca.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: payload})
	require.NoError(t, err)
	require.Equal(t, int64(1000), a.Used())
	require.Equal(t, int64(0), b.Used())
	_, err = cb.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: payload})
	require.NoError(t, err)
	require.Equal(t, int64(1000), b.Used())
}

func TestSmallPacketFitsInFloorWhenPoolIsFull(t *testing.T) {
	const floor = 32
	b := NewRecvBudget(148)
	sender := testRecvChannelBudget(t, 16, 1<<20, b, floor, nil)
	_, err := sender.recvPacketMsg(tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       false,
		Data:      bytes.Repeat([]byte("a"), 180),
	})
	require.NoError(t, err)
	require.Equal(t, int64(148), b.Used())

	vote := testRecvChannelBudget(t, 16, 1<<20, b, floor, nil)
	msg, err := vote.recvPacketMsg(tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       true,
		Data:      bytes.Repeat([]byte("v"), 20),
	})
	require.NoError(t, err)
	require.Len(t, msg, 20)
	require.Equal(t, int64(148), b.Used())
	require.False(t, vote.conn.condemned)
}

func TestFullPoolEvictsOldestIncomplete(t *testing.T) {
	b := NewRecvBudget(300)
	evicted := make(chan error, 1)
	older := testRecvChannelBudget(t, 16, 1<<20, b, 0, func(r interface{}) {
		evicted <- r.(error)
	})
	newer := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)

	_, err := older.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 80)})
	require.NoError(t, err)
	time.Sleep(2 * time.Millisecond)
	_, err = newer.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("b"), 220)})
	require.NoError(t, err)
	require.Equal(t, int64(300), b.Used())

	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 80)})
	require.NoError(t, err)
	require.Equal(t, 0, older.recvAccounted)
	require.True(t, older.conn.condemned)
	require.False(t, newer.conn.condemned)
	require.Equal(t, 220, newer.recvAccounted)
	require.Equal(t, 80, requester.recvAccounted)
	require.Equal(t, int64(300), b.Used())
	select {
	case err := <-evicted:
		require.ErrorIs(t, err, errEvictedForRecvBudget)
	default:
		t.Fatal("oldest incomplete holder was not stopped")
	}
}

func TestFullPoolEvictsOldestEqualHolder(t *testing.T) {
	b := NewRecvBudget(200)
	older := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	newer := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err := older.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 100)})
	require.NoError(t, err)
	time.Sleep(2 * time.Millisecond)
	_, err = newer.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("b"), 100)})
	require.NoError(t, err)

	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 100)})
	require.NoError(t, err)
	require.True(t, older.conn.condemned)
	require.False(t, newer.conn.condemned)
	require.Equal(t, 100, newer.recvAccounted)
}

func TestZeroRecvBudgetDefaultsTo1GiB(t *testing.T) {
	derived := NewRecvBudget(0)
	require.Equal(t, int64(0), derived.Limit())
	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	cfg.RecvBudget = derived
	cfg.MaxNumInboundPeers = 40
	cfg.MaxNumOutboundPeers = 10
	server, client := NetPipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	mconn := NewMConnectionWithConfig(client, []*ChannelDescriptor{{
		ID:                  0x01,
		Priority:            1,
		RecvBufferCapacity:  32,
		RecvMessageCapacity: 100 << 20,
	}}, func(byte, []byte) {}, func(interface{}) {}, cfg)
	require.Equal(t, int64(1<<30), mconn.budget.Limit())
	require.Equal(t, int64(1<<30), derived.Limit())

	explicit := NewRecvBudget(123)
	cfg.RecvBudget = explicit
	_ = NewMConnectionWithConfig(client, []*ChannelDescriptor{{
		ID:                  0x01,
		Priority:            1,
		RecvBufferCapacity:  32,
		RecvMessageCapacity: 100 << 20,
	}}, func(byte, []byte) {}, func(interface{}) {}, cfg)
	require.Equal(t, int64(123), explicit.Limit())
}

func TestDeliveredMessageIsNotEvicted(t *testing.T) {
	b := NewRecvBudget(300)
	delivered := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	incomplete := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)

	msg, err := delivered.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: bytes.Repeat([]byte("d"), 200)})
	require.NoError(t, err)
	require.Len(t, msg, 200)
	require.Equal(t, 200, delivered.recvAccounted)
	_, err = incomplete.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 100)})
	require.NoError(t, err)

	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 100)})
	require.NoError(t, err)
	require.False(t, delivered.conn.condemned)
	require.Equal(t, 200, delivered.recvAccounted)
	require.True(t, incomplete.conn.condemned)
	require.Equal(t, 100, requester.recvAccounted)
	require.Equal(t, int64(300), b.Used())
}

func TestOversizedChargeDoesNotEvictOthers(t *testing.T) {
	b := NewRecvBudget(300)
	holder := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	other := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err := holder.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 200)})
	require.NoError(t, err)
	_, err = other.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("b"), 50)})
	require.NoError(t, err)
	used := b.Used()

	requester := testRecvChannelBudget(t, 16, 10_000, b, 0, nil)
	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 400)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node exceeded in-flight receive budget")
	require.False(t, holder.conn.condemned)
	require.False(t, other.conn.condemned)
	require.Equal(t, 200, holder.recvAccounted)
	require.Equal(t, 50, other.recvAccounted)
	require.Equal(t, int64(0), int64(requester.recvAccounted))
	require.Equal(t, used, b.Used())
}

func TestGrowthThatCannotFitDoesNotEvictOthers(t *testing.T) {
	b := NewRecvBudget(300)
	holder := testRecvChannelBudget(t, 16, 10_000, b, 0, nil)
	other := testRecvChannelBudget(t, 16, 10_000, b, 0, nil)
	_, err := holder.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 250)})
	require.NoError(t, err)
	_, err = other.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("b"), 40)})
	require.NoError(t, err)
	used := b.Used()

	_, err = holder.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 100)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node exceeded in-flight receive budget")
	require.False(t, holder.conn.condemned)
	require.False(t, other.conn.condemned)
	require.Equal(t, 250, holder.recvAccounted)
	require.Equal(t, 40, other.recvAccounted)
	require.Equal(t, used, b.Used())
}

func TestDeliveredChargeBlocksEvictionWhenRequestCannotFit(t *testing.T) {
	b := NewRecvBudget(300)
	delivered := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	incomplete := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	msg, err := delivered.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: bytes.Repeat([]byte("d"), 220)})
	require.NoError(t, err)
	require.Len(t, msg, 220)
	_, err = incomplete.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 60)})
	require.NoError(t, err)
	used := b.Used()

	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 100)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node exceeded in-flight receive budget")
	require.False(t, delivered.conn.condemned)
	require.False(t, incomplete.conn.condemned)
	require.Equal(t, 220, delivered.recvAccounted)
	require.Equal(t, 60, incomplete.recvAccounted)
	require.Equal(t, used, b.Used())
}

func TestAssembleTimeoutScalesWithRecvRate(t *testing.T) {
	low := assembleTimeoutFor(40<<20, 512000)
	transfer := time.Duration(40<<20) * time.Second / 512000
	require.Greater(t, low, transfer)
	require.GreaterOrEqual(t, low, 156*time.Second)

	fast := assembleTimeoutFor(100<<20, 5120000)
	require.Equal(t, 60*time.Second, fast)
	require.Equal(t, 60*time.Second, assembleTimeoutFor(1, 0))

	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	cfg.RecvRate = 512000
	cfg.RecvAssembleTimeout = 0
	server, client := NetPipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	mconn := NewMConnectionWithConfig(client, []*ChannelDescriptor{{
		ID:                  0x01,
		Priority:            1,
		RecvBufferCapacity:  32,
		RecvMessageCapacity: 40 << 20,
	}}, func(byte, []byte) {}, func(interface{}) {}, cfg)
	require.Equal(t, low, mconn.recvAssembleTimeout())
}

func TestRecvBudgetRejectsThirdChannel(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	descs := []*ChannelDescriptor{
		{ID: 0x01, Priority: 1, RecvMessageCapacity: 10_000, RecvBufferCapacity: 32},
		{ID: 0x02, Priority: 1, RecvMessageCapacity: 8_000, RecvBufferCapacity: 32},
		{ID: 0x03, Priority: 1, RecvMessageCapacity: 7_000, RecvBufferCapacity: 32},
	}
	mconn := NewMConnectionWithConfig(client, descs, func(byte, []byte) {}, func(interface{}) {}, cfg)
	mconn.SetLogger(log.TestingLogger())
	t.Cleanup(func() {
		for _, ch := range mconn.channels {
			ch.releaseRecvAccounted()
		}
	})

	_, err := mconn.channels[0].recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 10_000)})
	require.NoError(t, err)
	_, err = mconn.channels[1].recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x02, EOF: false, Data: bytes.Repeat([]byte("b"), 8_000)})
	require.NoError(t, err)
	_, err = mconn.channels[2].recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x03, EOF: false, Data: bytes.Repeat([]byte("c"), 2_000)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "in-flight receive budget")
}

func TestGlobalRecvBudgetRejectsOversizedCharge(t *testing.T) {
	b := NewRecvBudget(150)
	ch := testRecvChannelBudget(t, 16, 10_000, b, 0, nil)
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 200)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node exceeded in-flight receive budget")
	require.Equal(t, int64(0), b.Used())
}

func TestRecvAssembleTimeout(t *testing.T) {
	server, client := NetPipe()
	defer server.Close()
	defer client.Close()

	errCh := make(chan struct{}, 1)
	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	cfg.RecvAssembleTimeout = 40 * time.Millisecond
	mconn := NewMConnectionWithConfig(client, []*ChannelDescriptor{{
		ID:                  0x01,
		Priority:            1,
		RecvMessageCapacity: 1 << 20,
		RecvBufferCapacity:  32,
	}}, func(byte, []byte) {}, func(interface{}) {
		select {
		case errCh <- struct{}{}:
		default:
		}
	}, cfg)
	mconn.SetLogger(log.TestingLogger())
	require.NoError(t, mconn.Start())
	t.Cleanup(func() { _ = mconn.Stop() })

	w := protoio.NewDelimitedWriter(server)
	require.NoError(t, mustWritePacket(w, tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: []byte("hi")}))

	select {
	case <-errCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected assemble timeout to stop the connection")
	}
}

func TestRecvLimitRejectsUnsolicitedSecondChunk(t *testing.T) {
	calls := 0
	ch := testRecvChannelBudget(t, 32, 1<<20, NewRecvBudget(1<<20), 1024, nil)
	ch.conn.config.RecvMsgLimit = func(byte) int {
		calls++
		return 1024
	}
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 1024)})
	require.NoError(t, err)
	require.Equal(t, 0, calls)

	_, err = ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: []byte("b")})
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds recv limit")
	require.Equal(t, 1, calls)

	_, err = ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: []byte("c")})
	require.Error(t, err)
	require.Equal(t, 1, calls, "the limit is cached until the message ends")
}

func TestRecvLimitAllowsRequestedMessage(t *testing.T) {
	ch := testRecvChannelBudget(t, 32, 1<<20, NewRecvBudget(1<<20), 1024, nil)
	ch.conn.config.RecvMsgLimit = func(byte) int { return 0 }
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 1024)})
	require.NoError(t, err)
	_, err = ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: true, Data: bytes.Repeat([]byte("b"), 2048)})
	require.NoError(t, err)
	require.Equal(t, 0, ch.recvLimit)
}

func TestCondemnKeepsDeliveredCharge(t *testing.T) {
	b := NewRecvBudget(400)
	victim := testTwoChannelConn(t, b)
	other := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)

	msg, err := victim.channelsIdx[0x02].recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x02, EOF: true, Data: bytes.Repeat([]byte("d"), 200)})
	require.NoError(t, err)
	require.Len(t, msg, 200)
	_, err = victim.channelsIdx[0x01].recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 150)})
	require.NoError(t, err)
	require.Equal(t, int64(350), b.Used())

	_, err = other.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 200)})
	require.NoError(t, err)
	require.True(t, victim.condemned)
	require.Equal(t, 0, victim.channelsIdx[0x01].recvAccounted)
	require.Equal(t, 200, victim.channelsIdx[0x02].recvAccounted)
	require.Equal(t, int64(400), b.Used())

	victim.channelsIdx[0x02].releaseRecvAccounted()
	require.Equal(t, int64(200), b.Used())
}

func TestUnprotectedRequesterDoesNotEvictProtected(t *testing.T) {
	b := NewRecvBudget(300)
	protected := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	protected.conn.config.RecvProtected = true
	inbound := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err := protected.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("p"), 200)})
	require.NoError(t, err)
	_, err = inbound.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("i"), 100)})
	require.NoError(t, err)

	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 150)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node exceeded in-flight receive budget")
	require.False(t, protected.conn.condemned)
	require.False(t, inbound.conn.condemned)
	require.Equal(t, 200, protected.recvAccounted)
	require.Equal(t, 100, inbound.recvAccounted)
}

func TestProtectedRequesterEvictsInbound(t *testing.T) {
	b := NewRecvBudget(300)
	protected := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	protected.conn.config.RecvProtected = true
	inbound := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	_, err := protected.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("p"), 220)})
	require.NoError(t, err)
	time.Sleep(2 * time.Millisecond)
	_, err = inbound.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("i"), 80)})
	require.NoError(t, err)

	requester := testRecvChannelBudget(t, 16, 1<<20, b, 0, nil)
	requester.conn.config.RecvProtected = true
	_, err = requester.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("c"), 80)})
	require.NoError(t, err)
	require.False(t, protected.conn.condemned)
	require.True(t, inbound.conn.condemned)
	require.Equal(t, 220, protected.recvAccounted)
	require.Equal(t, 80, requester.recvAccounted)
}

func TestAssembleTimerRearmsOnlyWhenDeadlineChanges(t *testing.T) {
	server, client := NetPipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	cfg.RecvAssembleTimeout = time.Hour
	mconn := NewMConnectionWithConfig(client, []*ChannelDescriptor{{
		ID:                  0x01,
		Priority:            1,
		RecvBufferCapacity:  32,
		RecvMessageCapacity: 1 << 20,
	}}, func(byte, []byte) {}, func(interface{}) {}, cfg)
	mconn.SetLogger(log.TestingLogger())
	require.NoError(t, mconn.Start())
	t.Cleanup(func() { _ = mconn.Stop() })

	ch := mconn.channels[0]
	_, err := ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: bytes.Repeat([]byte("a"), 64)})
	require.NoError(t, err)
	timer := mconn.assembleTimer
	require.NotNil(t, timer)
	for i := 0; i < 100; i++ {
		_, err = ch.recvPacketMsg(tmp2p.PacketMsg{ChannelID: 0x01, EOF: false, Data: []byte("b")})
		require.NoError(t, err)
	}
	require.Same(t, timer, mconn.assembleTimer)
}

func testRecvChannel(t *testing.T, bufCap, msgCap int) *Channel {
	t.Helper()
	return testRecvChannelBudget(t, bufCap, msgCap, nil, 0, nil)
}

func testRecvChannelBudget(t *testing.T, bufCap, msgCap int, budget *RecvBudget, packetSize int, onError func(interface{})) *Channel {
	t.Helper()
	return testRecvChannelBudgetID(t, 0x01, bufCap, msgCap, budget, packetSize, onError)
}

func testRecvChannelBudgetID(t *testing.T, chID byte, bufCap, msgCap int, budget *RecvBudget, packetSize int, onError func(interface{})) *Channel {
	t.Helper()
	mconn := testMConn(t, []*ChannelDescriptor{{
		ID:                  chID,
		Priority:            1,
		RecvBufferCapacity:  bufCap,
		RecvMessageCapacity: msgCap,
	}}, budget, packetSize, onError)
	return mconn.channels[0]
}

func testTwoChannelConn(t *testing.T, budget *RecvBudget) *MConnection {
	t.Helper()
	return testMConn(t, []*ChannelDescriptor{
		{ID: 0x01, Priority: 1, RecvBufferCapacity: 16, RecvMessageCapacity: 1 << 20},
		{ID: 0x02, Priority: 1, RecvBufferCapacity: 16, RecvMessageCapacity: 1 << 20},
	}, budget, 0, nil)
}

func testMConn(t *testing.T, descs []*ChannelDescriptor, budget *RecvBudget, packetSize int, onError func(interface{})) *MConnection {
	t.Helper()
	server, client := NetPipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	cfg := DefaultMConnConfig()
	cfg.PingInterval = time.Hour
	cfg.PongTimeout = time.Minute
	cfg.MaxPacketMsgPayloadSize = packetSize
	cfg.RecvBudget = budget
	if onError == nil {
		onError = func(interface{}) {}
	}
	mconn := NewMConnectionWithConfig(client, descs, func(byte, []byte) {}, onError, cfg)
	mconn.SetLogger(log.TestingLogger())
	return mconn
}

func mustWritePacket(w protoio.Writer, packet tmp2p.PacketMsg) error {
	_, err := w.WriteMsg(mustWrapPacket(&packet))
	return err
}

type stopper interface {
	Stop() error
}

func stopAll(t *testing.T, stoppers ...stopper) func() {
	return func() {
		for _, s := range stoppers {
			if err := s.Stop(); err != nil {
				t.Log(err)
			}
		}
	}
}

// makeSecretNetConnPair returns two SecretConnections joined by net.Pipe.
// An MConnection needs a net.Conn underneath, which the io.Pipe pair of
// makeSecretConnPair is not.
func makeSecretNetConnPair(t *testing.T) (foo, bar *SecretConnection) {
	t.Helper()
	fooConn, barConn := NetPipe()
	var (
		fooErr, barErr error
		wg             sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		foo, fooErr = MakeSecretConnection(fooConn, ed25519.GenPrivKey())
	}()
	go func() {
		defer wg.Done()
		bar, barErr = MakeSecretConnection(barConn, ed25519.GenPrivKey())
	}()
	wg.Wait()
	require.NoError(t, fooErr)
	require.NoError(t, barErr)
	return foo, bar
}

// A running MConnection over a SecretConnection charges RecvRate for what is
// on the wire: whole sealed frames, however little payload they carry.
func TestMConnectionMetersSealedFrames(t *testing.T) {
	const sealedFrameSize = totalFrameSize + aeadSizeOverhead

	foo, bar := makeSecretNetConnPair(t)
	chDescs := []*ChannelDescriptor{{ID: 0x01, Priority: 1, SendQueueCapacity: 1}}
	received := make(chan []byte, 1)

	sender := NewMConnectionWithConfig(foo, chDescs, func(byte, []byte) {}, func(any) {}, DefaultMConnConfig())
	sender.SetLogger(log.TestingLogger().With("module", "sender"))
	receiver := NewMConnectionWithConfig(
		bar,
		chDescs,
		func(_ byte, msgBytes []byte) { received <- append([]byte(nil), msgBytes...) },
		func(any) {},
		DefaultMConnConfig(),
	)
	receiver.SetLogger(log.TestingLogger().With("module", "receiver"))
	require.NoError(t, sender.Start())
	require.NoError(t, receiver.Start())
	t.Cleanup(stopAll(t, sender, receiver))

	// Two bytes of payload travel as one sealed frame.
	msg := []byte("hi")
	require.True(t, sender.Send(0x01, msg))
	select {
	case got := <-received:
		require.Equal(t, msg, got)
	case <-time.After(5 * time.Second):
		t.Fatal("message not received")
	}

	// The monitor publishes its byte count on a sample boundary, so poll for
	// it. The count is compared with a lower bound and a divisor, not with an
	// exact value: how many frames a message takes depends on when the sender
	// flushes.
	var counted int64
	require.Eventually(t, func() bool {
		counted = receiver.Status().RecvMonitor.Bytes
		return counted >= sealedFrameSize
	}, 5*time.Second, 20*time.Millisecond, "the receive monitor counted less than one sealed frame")
	require.Zero(t, counted%sealedFrameSize, "the receive monitor counts whole sealed frames, got %d bytes", counted)
}

// A running MConnection is stopped by an empty frame. Before the check in
// SecretConnection.Read it stayed inside one ReadMsg, reading frame after
// frame without ever charging the receive monitor.
func TestMConnectionStopsOnZeroChunk(t *testing.T) {
	// One whole packet, as the sender would put it on the stream.
	var packetBuf bytes.Buffer
	_, err := protoio.NewDelimitedWriter(&packetBuf).WriteMsg(mustWrapPacket(&tmp2p.PacketMsg{
		ChannelID: 0x01,
		EOF:       true,
		Data:      make([]byte, 100),
	}))
	require.NoError(t, err)
	packet := packetBuf.Bytes()

	testCases := []struct {
		name string
		// prefix is sent as an honest frame before the empty one.
		prefix []byte
	}{
		{name: "at a packet boundary"},
		// The length prefix is read, the body is not complete yet. Only the
		// check in SecretConnection.Read ends this case: io.ReadFull keeps
		// calling a reader that returns (0, nil).
		{name: "inside a packet", prefix: packet[:len(packet)/2]},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			foo, bar := makeSecretNetConnPair(t)
			t.Cleanup(func() { _ = foo.Close() })

			errCh := make(chan any, 1)
			receiver := NewMConnectionWithConfig(
				bar,
				[]*ChannelDescriptor{{ID: 0x01, Priority: 1, SendQueueCapacity: 1}},
				func(byte, []byte) {},
				func(r any) { errCh <- r },
				DefaultMConnConfig(),
			)
			receiver.SetLogger(log.TestingLogger())
			require.NoError(t, receiver.Start())
			t.Cleanup(stopAll(t, receiver))

			if len(tc.prefix) > 0 {
				_, err := foo.Write(tc.prefix)
				require.NoError(t, err)
			}
			require.NoError(t, writeZeroChunk(foo))
			select {
			case r := <-errCh:
				err, ok := r.(error)
				require.True(t, ok, "onError got %T: %v", r, r)
				require.ErrorContains(t, err, "chunkLength is zero")
			case <-time.After(5 * time.Second):
				t.Fatal("an empty frame did not stop the connection")
			}
			require.False(t, receiver.IsRunning())
		})
	}
}
