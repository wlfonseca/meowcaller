package meowcaller

import (
	"context"
	"encoding/binary"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
	waBinary "go.mau.fi/whatsmeow/binary"

	"github.com/purpshell/meowcaller/mlow"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/purpshell/meowcaller/stun"
)

// Servidor de voz local com UDP, DTLS e SCTP de verdade. O outro lado da ligação é
// roteirizado pelo teste: sequência, relógio e relay de cada pacote são escolhidos aqui.
type simRelay struct {
	t    *testing.T
	addr *net.UDPAddr
	ln   net.Listener
	mu   sync.Mutex
	dc   *datachannel.DataChannel
	got  [][]byte
	mute bool // recebe e não responde
	open int  // conexões aceitas
}

func newSimRelay(t *testing.T) *simRelay {
	t.Helper()
	cert, err := selfsign.GenerateSelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, dtls.WithCertificates(cert))
	if err != nil {
		t.Fatal(err)
	}
	r := &simRelay{t: t, ln: ln, addr: ln.Addr().(*net.UDPAddr)}
	go r.accept()
	t.Cleanup(r.stop)
	return r
}

func (r *simRelay) accept() {
	for {
		conn, err := r.ln.Accept()
		if err != nil {
			return
		}
		go r.serve(conn)
	}
}

func (r *simRelay) serve(conn net.Conn) {
	assoc, err := sctp.ServerWithOptions(sctp.WithNetConn(conn), sctp.WithName("sim-relay"))
	if err != nil {
		return
	}
	stream, err := assoc.OpenStream(0, sctp.PayloadTypeWebRTCBinary)
	if err != nil {
		return
	}
	dc, err := datachannel.Client(stream, &datachannel.Config{
		ChannelType: datachannel.ChannelTypePartialReliableRexmitUnordered,
		Negotiated:  true, Label: relay.DataChannelLabel, LoggerFactory: logging.NewDefaultLoggerFactory(),
	})
	if err != nil {
		return
	}
	r.mu.Lock()
	r.dc = dc
	r.open++
	r.mu.Unlock()
	buf := make([]byte, 2000)
	for {
		n, err := dc.Read(buf)
		if err != nil {
			return
		}
		p := append([]byte(nil), buf[:n]...)
		r.mu.Lock()
		r.got = append(r.got, p)
		mute := r.mute
		r.mu.Unlock()
		if mt, ok := stun.StunMessageType(p); ok && mt == msgWhatsappPing && !mute {
			pong := append([]byte(nil), p...)
			binary.BigEndian.PutUint16(pong, msgWhatsappPong)
			_, _ = dc.Write(pong)
		}
	}
}

func (r *simRelay) send(p []byte) {
	r.mu.Lock()
	dc := r.dc
	r.mu.Unlock()
	if dc == nil {
		r.t.Error("relay sem conexão")
		return
	}
	if _, err := dc.Write(p); err != nil {
		r.t.Errorf("relay send: %v", err)
	}
}

func (r *simRelay) drop() {
	r.mu.Lock()
	dc := r.dc
	r.dc = nil
	r.mu.Unlock()
	_ = dc.Close()
}

func (r *simRelay) stop() {
	_ = r.ln.Close()
	r.mu.Lock()
	dc := r.dc
	r.mu.Unlock()
	if dc != nil {
		_ = dc.Close()
	}
}

func (r *simRelay) setMute(v bool) { r.mu.Lock(); r.mute = v; r.mu.Unlock() }
func (r *simRelay) conns() int     { r.mu.Lock(); defer r.mu.Unlock(); return r.open }

func (r *simRelay) packets(kind relay.RelayPacketKind) (out [][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.got {
		if relay.ClassifyRelayPacket(p) == kind {
			out = append(out, p)
		}
	}
	return
}

func (r *simRelay) endpoint(name string) relayEndpoint {
	return relayEndpoint{relayName: name, addresses: []relayAddress{{ipv4: "127.0.0.1", port: uint16(r.addr.Port)}}}
}

const (
	simSelf = "111111111111111:0@lid"
	simPeer = "222222222222222:0@lid"
)

type recordedSink struct {
	mu sync.Mutex
	at []time.Time
	f  [][]float32
}

func (s *recordedSink) WriteFrame(f []float32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.at, s.f = append(s.at, time.Now()), append(s.f, append([]float32(nil), f...))
	return nil
}
func (s *recordedSink) Close() error { return nil }

func rms(f []float32) float64 {
	var e float64
	for _, v := range f {
		e += float64(v) * float64(v)
	}
	return math.Sqrt(e / float64(max(1, len(f))))
}

// loud conta os blocos com voz; o recorte por bloco revela corte no meio da fala.
func (s *recordedSink) loud() (n int) {
	for _, v := range s.levels() {
		if v > 0.05 {
			n++
		}
	}
	return
}

func (s *recordedSink) levels() []float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]float64, len(s.f))
	for i := range s.f {
		out[i] = rms(s.f[i])
	}
	return out
}

func (s *recordedSink) samples() (out []float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.f {
		for _, v := range f {
			out = append(out, float64(v))
		}
	}
	return
}

// simCall é uma ligação recebida já atendida, com o caminho de mídia real rodando.
type simCall struct {
	t      *testing.T
	eng    *engine
	call   *Call
	sink   *recordedSink
	relays []*simRelay
	key    []byte
	pipe   *MediaPipeline
	ssrc   uint32
	enc    *mlow.MlowEncoder
	phase  float64
	ended  chan string
	nodes  chan waBinary.Node
	rtcpN  uint32
}

func (c *simCall) selfSSRC() uint32 {
	s, _ := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(simSelf), 0)
	return s
}

func startSimCall(t *testing.T, relays ...*simRelay) *simCall {
	t.Helper()
	return startSimCallWith(t, nil, relays...)
}

func startSimCallWith(t *testing.T, setup func(*simCall), relays ...*simRelay) *simCall {
	t.Helper()
	eng, call := testEngineWithIncomingCall()
	c := &simCall{t: t, eng: eng, call: call, sink: &recordedSink{}, relays: relays, key: iota32(),
		enc: mlow.NewMlowEncoder(), ended: make(chan string, 1), nodes: make(chan waBinary.Node, 8)}
	eng.sendCallNode = func(_ context.Context, n waBinary.Node) error { c.nodes <- n; return nil }
	call.OnEnd(func(reason string) { c.ended <- reason })
	call.Receive(c.sink)
	rd := &relayData{relayKeyASCII: []byte("key"), relayTokens: [][]byte{[]byte("token")}}
	for i, r := range relays {
		rd.endpoints = append(rd.endpoints, r.endpoint(string(rune('a'+i))))
	}
	m := eng.calls["CID"]
	m.callKey, m.selfLID, m.peerLID, m.relay = c.key, simSelf, simPeer, rd
	var err error
	if c.ssrc, err = rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(simPeer), 0); err != nil {
		t.Fatal(err)
	}
	if c.pipe, err = NewMediaPipeline(c.key, simPeer, simSelf, c.ssrc, FrameSamples); err != nil {
		t.Fatal(err)
	}
	if setup != nil {
		setup(c)
	}
	eng.maybeStartMedia("CID")
	t.Cleanup(func() {
		eng.finishCall("CID", "test")
		time.Sleep(50 * time.Millisecond)
	})
	return c
}

func (c *simCall) wait(what string, limit time.Duration, ok func() bool) {
	c.t.Helper()
	for end := time.Now().Add(limit); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			c.t.Fatalf("esperando: %s", what)
		}
	}
}

func (c *simCall) waitConnected() {
	c.t.Helper()
	for _, r := range c.relays {
		c.wait("conexão com o relay", 5*time.Second, func() bool { return len(r.packets(relay.RelayPacketStun)) >= 2 })
	}
}

// voice devolve um bloco de fala (tom) codificado.
func (c *simCall) voice() []byte {
	f := make([]float32, FrameSamples)
	for i := range f {
		f[i] = float32(0.4 * math.Sin(c.phase))
		c.phase += 2 * math.Pi * 300 / SampleRate
	}
	p, err := c.enc.Encode(f)
	if err != nil {
		c.t.Fatal(err)
	}
	return p
}

func (c *simCall) packet(seq uint16, ts uint32, payload []byte) []byte {
	p, err := c.pipe.ProtectRTP(&rtp.RtpHeader{PayloadType: rtp.RtpPayloadTypeOpus, SequenceNumber: seq, Timestamp: ts, Ssrc: c.ssrc}, payload)
	if err != nil {
		c.t.Fatal(err)
	}
	return p
}

// talk manda n blocos de fala no ritmo real, a partir de seq/ts, pelo relay r.
func (c *simCall) talk(r *simRelay, seq uint16, ts uint32, n int) {
	tick := time.NewTicker(60 * time.Millisecond)
	defer tick.Stop()
	for i := range n {
		r.send(c.packet(seq+uint16(i), ts+uint32(i*FrameSamples), c.voice()))
		<-tick.C
	}
}

func (c *simCall) rtcp(r *simRelay, plain []byte) {
	keys, err := srtp.DeriveE2eSrtcpKeys(c.key, rtp.FormatE2ESrtpParticipantID(simPeer))
	if err != nil {
		c.t.Fatal(err)
	}
	c.rtcpN++
	p, err := srtp.ProtectSrtcp(&keys, c.ssrc, c.rtcpN, plain)
	if err != nil {
		c.t.Fatal(err)
	}
	r.send(p)
}

func (c *simCall) stats() InboundAudioStats { return c.call.InboundAudioStats() }

func seqOf(p []byte) uint16 { return binary.BigEndian.Uint16(p[2:]) }

func shortRelayTimers(t *testing.T, rx time.Duration, backoff ...time.Duration) {
	oldRx, oldBackoff := relayRxTimeout, relayRedialBackoff
	relayRxTimeout, relayRedialBackoff = rx, backoff
	t.Cleanup(func() { relayRxTimeout, relayRedialBackoff = oldRx, oldBackoff })
}

func failingPacketConn(*net.UDPAddr) (net.PacketConn, error) { return nil, net.ErrClosed }
