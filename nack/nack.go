package nack

import (
	"context"
	"encoding/binary"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/lightwebinc/shard-common/frame"
	"github.com/lightwebinc/shard-listener/discovery"
	"github.com/lightwebinc/shard-listener/metrics"
)

// TrackerConfig holds tuning parameters for the gap tracker.
type TrackerConfig struct {
	JitterMax         time.Duration // Max random hold-off before first NACK (NORM suppression window)
	BackoffBase       time.Duration // Base delay for retry backoff; doubles per failed round (default 500ms)
	BackoffMax        time.Duration // Cap on exponential backoff between retries
	MaxRetries        int           // Max failed recovery rounds before declaring unrecoverable (tier hops are free)
	GapTTL            time.Duration // Max lifetime of a gap entry (~Bitcoin block interval)
	TailTTL           time.Duration // Max idle time before a flow entry is evicted; 0 = GapTTL
	SeqResetThreshold uint64        // A live frame with seqNum <= threshold on an established flow is a proxy restart if it is a new frame at that number (see ObserveFrom; default 100)
	// MaxFlows caps the per-source flow table so a burst of thousands of DISTINCT new
	// sources (a flood, before the idle-age-out sweep frees slots) cannot exhaust memory.
	// At the cap, a NEW source is not gap-tracked (its frames still forward, only NACK
	// recovery is skipped for it) until a slot frees via age-out. 0 = unbounded (legacy).
	MaxFlows int
	// MaxForwardJump bounds an in-flow loss burst: a forward SeqNum jump of up to
	// this many missing frames on an established flow is loss, and every missing
	// SeqNum is registered and NACKed, whatever the flow's rate. A LARGER jump is
	// an EMITTER CHANGE (anycast failover between long-lived proxies with
	// divergent in-memory counters for one HashKey), and the flow re-baselines
	// instead of NACKing a phantom range. Size it to the largest burst the flow
	// must repair: the flow's frame rate times the longest outage (a 9,000-byte
	// plane at 1 GB/s carries about 4,096 frames in 37 ms). 0 = default 4096.
	MaxForwardJump uint64
	// MaxPendingPerFlow bounds the gaps one flow holds pending, so a sender
	// that jumps again and again cannot grow the table without limit. A missing
	// SeqNum past the bound is booked detected and unrecovered (reason
	// "capacity") instead of registered. 0 = default 16 x MaxForwardJump.
	MaxPendingPerFlow int
	// MaxPendingTotal bounds the gaps held pending across ALL flows, so many
	// flows losing at once (MaxFlows x MaxPendingPerFlow) cannot exhaust
	// memory. Past it a missing SeqNum is booked detected and unrecovered
	// (reason "capacity") and tail probes wait. 0 = unbounded.
	MaxPendingTotal int
	// TailProbe enables speculative probing of the next expected SeqNum on a flow
	// that has gone quiet. Gap detection is otherwise INFERENTIAL: frame N is only
	// known lost when N+1 arrives, so the last frames before a sender goes idle,
	// and losses on very low-rate flows, are invisible no matter how good the
	// retry path is. A probe asks the question the missing successor frame would
	// have answered. It needs no protocol addition: BRC-126 already defines a MISS
	// response, so a probe for a SeqNum that was never emitted is answered cheaply
	// and definitively.
	TailProbe bool
	// TailProbeIdleFactor multiplies the flow's smoothed inter-arrival estimate to
	// decide when silence is abnormal. Too low and healthy jitter triggers probes;
	// too high and the tail sits unrecovered. 0 = default 4.
	TailProbeIdleFactor float64
	// TailProbeMinIdle floors the idle threshold so a fast flow (sub-millisecond
	// inter-arrival) does not probe continuously. 0 = default 500ms.
	TailProbeMinIdle time.Duration
	// TailProbeMaxMisses stops probing a flow after this many consecutive MISS
	// answers, the sender is genuinely idle, not lossy. Reset by new traffic.
	// 0 = default 3.
	TailProbeMaxMisses int
}

// Tail-probe defaults. Chosen so a probe costs at most a handful of 64-byte
// NACKs per flow per idle period and then stops, the mechanism must not turn
// every idle flow into standing traffic.
const (
	defaultTailProbeIdleFactor = 4.0
	defaultTailProbeMinIdle    = 500 * time.Millisecond
	defaultTailProbeMaxMisses  = 3
)

// defaultMaxForwardJump is MaxForwardJump's default, and defaultPendingFactor
// sizes MaxPendingPerFlow's default from it.
const (
	defaultMaxForwardJump = 4096
	defaultPendingFactor  = 16
)

// groupBlockBroadcast is the reserved group index for BRC-131 block control frames.
// Mirrors shard.GroupBlockBroadcast = 0xFFFE without importing the shard package.
const groupBlockBroadcast uint32 = 0xFFFE

// groupSubtreeDataAnnounce is the reserved group index for BRC-132 subtree data frames.
// Mirrors shard.GroupSubtreeDataAnnounce = 0xFFFB without importing the shard package.
const groupSubtreeDataAnnounce uint32 = 0xFFFB

// groupCoinbaseFlow is the virtual group index for BRC-133 coinbase frames.
// Like groupAnchorFlow it never appears in an IPv6 address and is not carried
// on the NACK wire: it exists so a coinbase flow is counted separately from
// the block announces it shares GroupBlockBroadcast with. Standalone BRC-133
// coinbase carriage is deprecated and retained, and the block-control gate
// (default on) drops those frames, so this label only appears when an operator
// has disabled the gate. The index stays reserved.
const groupCoinbaseFlow uint32 = 0xFFF8

// groupAnchorFlow is the virtual group index for BRC-134 anchor transaction frames.
// Anchors share the GroupBlockBroadcast multicast address on the wire but use a
// dedicated groupIdx for HashKey derivation so they have their own SeqNum counter.
const groupAnchorFlow uint32 = 0xFFF9

// flowLabel returns "brc131" for block control flows, "brc132" for subtree data
// flows, "brc134" for anchor transaction flows, and "brc124" for all others.
func flowLabel(groupIdx uint32) string {
	switch groupIdx {
	case groupBlockBroadcast:
		return "brc131"
	case groupSubtreeDataAnnounce:
		return "brc132"
	case groupCoinbaseFlow:
		return "brc133"
	case groupAnchorFlow:
		return "brc134"
	default:
		if groupIdx >= 0x1000 && groupIdx <= 0x1FFF {
			return "brc148" // BEEF object plane band (BRC-148 domain 0x1)
		}
		return "brc124"
	}
}

// srcStr renders a source IP as a metric label value, lazily (only at the rare
// gap/NACK emit sites, never on the per-frame hot path). "" for a nil source.
func srcStr(ip net.IP) string {
	if ip == nil {
		return ""
	}
	return ip.String()
}

// flowState tracks one active per-flow sequence stream.
//
// Flows are keyed by hashKey = XXH64(senderIPv6 || groupIdx || subtreeID).
// A gap is detected whenever seqNum > lastSeqNum+1.
type flowState struct {
	lastSeqNum uint64
	groupIdx   uint32
	subtreeID  [32]byte
	flowType   string               // "brc131" or "brc124"
	source     net.IP               // multicast source address (for per-source loss attribution)
	pending    map[uint64]*gapEntry // keyed by missing seqNum
	lastSeen   time.Time
	// abandoned remembers seqNums booked unrecovered, for a bounded window, so
	// a frame that turns up afterwards (a multicast retransmit that outran the
	// NACK deadline) is booked as a LATE FILL instead of leaving the flow
	// reading as lossy when nothing was lost. Bounded by abandonedTTL and
	// abandonedMax, purged by the sweep.
	abandoned map[uint64]time.Time
	// ewmaIPG is a smoothed inter-arrival estimate (per OBSERVED frame), taken
	// where Observe runs. It sizes the tail probe's idle threshold and an
	// emitter change's transition tail. It never decides whether a jump is
	// loss: it measures the listener's processing cadence, which under a
	// receive backlog is not the sender's (see ObserveFrom). 0 until two frames
	// seen.
	ewmaIPG time.Duration
	// contiguous counts consecutive in-order frames: how settled ewmaIPG is. A
	// re-baseline only NACK-recovers its transition tail once the rate estimate is
	// trustworthy (contiguous >= minContiguousForRecover); reset on any gap/re-baseline.
	contiguous uint64
	// samples counts the inter-arrival samples behind ewmaIPG since the rate was
	// last learned. Unlike contiguous, an ordinary gap does not reset it: step 6
	// never feeds ewmaIPG, so a lost frame leaves the estimate as settled as it
	// was. Reset only where ewmaIPG is (emitter change). Gates the tail probe.
	samples uint64
	// probeMisses counts consecutive tail probes answered MISS. Reset by any new
	// frame, so a flow that goes quiet, is confirmed idle, then resumes, is
	// eligible to probe again on its next tail.
	probeMisses int
	// probing is the SeqNum of the in-flight tail probe (0 = none), so a slow
	// probe is not re-issued on every 100ms sweep.
	probing uint64
	// owner is the id of the listener worker that observes this flow, or
	// ownerUnknown. A unicast retransmit must be re-injected into THAT worker:
	// reassembly state is per-worker (SO_REUSEPORT pins a source's 4-tuple to
	// one worker), so a recovered fragment fed to any other worker lands in a
	// buffer holding none of its siblings and the object never completes.
	// Re-stamped on every Observe, so a re-hash that moves the flow follows it.
	owner int
	// candidate is a source other than the emitter that has advanced the flow
	// candidateRun times in a row. It becomes the emitter at emitterConfirm
	// (see noteAdvance).
	candidate    net.IP
	candidateRun int
	// early holds the frames the flow saw at SeqNums 1..earlyFramesMax, the
	// evidence that tells a retransmit of an early frame from a restarted
	// emitter's new one (see restarted). nil until the flow holds one.
	early *earlyFrames
	// retired is early as it stood when the last restart retired that
	// numbering. Its frames can still be retransmitted, for any listener's
	// gap from before the restart, and must not read as a second restart.
	// One numbering back, kept until the next restart replaces it.
	retired *earlyFrames
}

// emitterConfirm is how many advancing frames in a row a new source must send
// before it becomes the flow's emitter. A repair can advance a flow too:
// a frame this listener lost at the tail, answered for another listener's
// probe or NACK before this listener knew it was missing. One such frame, or
// a short run of them, must not take the emitter over; a relay or proxy that
// took the stream over keeps advancing it.
const emitterConfirm = 8

// noteAdvance records the source of a frame that advances the stream. The
// first source a flow sees is its emitter. A different source becomes the
// emitter once it has advanced the flow emitterConfirm times in a row, with
// no advancing frame from the emitter and no replayed frame from itself in
// between. A frame with no source (re-injected) changes nothing.
func (fs *flowState) noteAdvance(source net.IP) {
	switch {
	case source == nil:
	case fs.source == nil:
		fs.source = source
	case source.Equal(fs.source):
		fs.candidate, fs.candidateRun = nil, 0
	case source.Equal(fs.candidate):
		fs.candidateRun++
		if fs.candidateRun >= emitterConfirm {
			fs.source, fs.candidate, fs.candidateRun = source, nil, 0
		}
	default:
		fs.candidate, fs.candidateRun = source, 1
	}
}

// noteReplay records the source of a frame from the flow's past: a fill, a
// late fill or a duplicate. A source that replays the flow is a retry
// endpoint, so it stops being a candidate emitter.
func (fs *flowState) noteReplay(source net.IP) {
	if source != nil && source.Equal(fs.candidate) {
		fs.candidate, fs.candidateRun = nil, 0
	}
}

// earlyFramesMax bounds the SeqNums whose frame a flow remembers: 1..128, the
// default restart threshold (100) with room to spare.
const earlyFramesMax = 128

// earlyFrames is a two-byte fingerprint of the frame a flow saw at each SeqNum
// 1..earlyFramesMax. A retransmit is the cached frame verbatim, so it matches;
// a restarted emitter numbers new frames from 1, so they differ. Equal frames
// always match, so a fingerprint collision (1 in 65,536 per early frame) never
// invents a restart. It can delay one to the next early frame compared. And a
// new frame that collides with the retired numbering's frame at its SeqNum,
// before this numbering holds that SeqNum, is refused as a retired replay: it
// neither advances the flow nor fills its gap, so that SeqNum is booked
// unrecovered although the frame was delivered (the tracker does not gate
// delivery).
type earlyFrames struct {
	held [earlyFramesMax / 64]uint64 // bit seq-1 set: fp[seq-1] is held
	fp   [earlyFramesMax]uint16
}

// get returns the fingerprint held for seq, if any. A nil e holds none.
func (e *earlyFrames) get(seq uint64) (uint16, bool) {
	if e == nil || seq == 0 || seq > earlyFramesMax {
		return 0, false
	}
	i := seq - 1
	if e.held[i/64]&(1<<(i%64)) == 0 {
		return 0, false
	}
	return e.fp[i], true
}

// holds reports whether e holds fp for seq.
func (e *earlyFrames) holds(seq uint64, fp uint16) bool {
	held, ok := e.get(seq)
	return ok && held == fp
}

// frameFingerprint folds a frame's identity (its TxID or ContentID) to two
// bytes. ok is false for a frame with no identity of its own (zero).
func frameFingerprint(id [32]byte) (fp uint16, ok bool) {
	if id == ([32]byte{}) {
		return 0, false
	}
	w := binary.LittleEndian.Uint64(id[0:8]) ^ binary.LittleEndian.Uint64(id[8:16]) ^
		binary.LittleEndian.Uint64(id[16:24]) ^ binary.LittleEndian.Uint64(id[24:32])
	w ^= w >> 32
	w ^= w >> 16
	return uint16(w), true
}

// noteFrame records the identity of the frame the flow now holds at seqNum,
// when seqNum is early and the frame has an identity. A retired replay never
// gets here (see retiredReplay).
func (fs *flowState) noteFrame(seqNum uint64, id [32]byte) {
	if seqNum == 0 || seqNum > earlyFramesMax {
		return
	}
	fp, ok := frameFingerprint(id)
	if !ok {
		return
	}
	if fs.early == nil {
		fs.early = &earlyFrames{}
	}
	i := seqNum - 1
	fs.early.held[i/64] |= 1 << (i % 64)
	fs.early.fp[i] = fp
}

// retiredReplay reports whether the frame at seqNum belongs to the numbering
// the last restart retired: a retransmit, for a gap from before the restart.
// The current numbering comes first: a frame it holds at that SeqNum is its
// own (a duplicate). Otherwise a frame equal to the retired numbering's there
// is a retired replay, which the current numbering must not count anywhere:
// no fill, no advance, no gaps, no identity recorded (see ObserveFrom).
func (fs *flowState) retiredReplay(seqNum uint64, id [32]byte) bool {
	if fs.retired == nil || seqNum == 0 || seqNum > earlyFramesMax {
		return false
	}
	fp, ok := frameFingerprint(id)
	if !ok || fs.early.holds(seqNum, fp) {
		return false
	}
	return fs.retired.holds(seqNum, fp)
}

// restarted reports whether a live frame at seqNum, at or below the restart
// threshold on a flow past it, begins a new numbering of the flow (a proxy
// restart, or a failover to a proxy with a fresh counter). The frame is
// compared with the one the flow saw at that SeqNum (a frame of the retired
// numbering never gets here). The same frame is a retransmit, whatever its
// source, because a retry endpoint on the emitter's node, or behind a relay,
// sends from the emitter's address. A different frame is a restart, whatever
// its source. With nothing to compare (the flow holds no frame at that
// SeqNum, or the frame has no identity of its own), only a frame from the
// flow's emitter is a restart.
func (fs *flowState) restarted(seqNum uint64, id [32]byte, source net.IP) bool {
	if fp, ok := frameFingerprint(id); ok {
		if held, ok := fs.early.get(seqNum); ok {
			return held != fp
		}
	}
	return source.Equal(fs.source)
}

// ownerUnknown marks a flow whose observing worker is not known, a gap
// registered through the legacy [Tracker.Observe] entry point. Such gaps fall
// back to the single callback set by [Tracker.SetRecoverFunc]; with neither,
// unicast recovery is off for that gap and the gap is booked unrecovered rather
// than silently cancelled.
const ownerUnknown = -1

// minContiguousForRecover is how many consecutive in-order frames must have settled the
// inter-arrival estimate before a re-baseline trusts it enough to NACK-recover the
// transition tail. Below it, the estimate is too noisy to size the tail, so the
// re-baseline registers none of the jump. The tail probe asks the same of the
// estimate's samples (flowState.samples).
const minContiguousForRecover = 16

// gapEntry holds retry state for a single missing frame.
//
// retries and failRounds track two different things. retries counts every NACK
// attempt (including the immediate tier-escalation hops that walk retry1 →
// retry2 → retry3 on a MISS) and is used only for observability. failRounds
// counts consecutive *failed recovery rounds*, a timeout, or a MISS once the
// deepest tier has been reached, and drives both the exponential backoff
// magnitude and the unrecoverable cap. Escalating through tiers is free: it
// does not grow the backoff or consume the retry budget, so a deep topology
// gets the same number of real retries at the warm cache as a shallow one.
type gapEntry struct {
	hashKey     uint64
	seqNum      uint64 // the missing sequence number
	groupIdx    uint32
	subtreeID   [32]byte // for NACK SubtreeID field
	source      net.IP   // multicast source address (per-source loss attribution)
	retries     int      // total NACK attempts (observability only)
	failRounds  int      // consecutive failed recovery rounds (backoff + eviction cap)
	nextAttempt time.Time
	deadline    time.Time // absolute eviction deadline
	endpointIdx int       // index into registry snapshot, clamped to the deepest tier
	// speculative marks a tail probe: a NACK for a SeqNum that may never have been
	// emitted. It is a QUESTION, not an observed loss, so it must never count as a
	// detected gap, otherwise every idle flow inflates the unrecovered ratio with
	// phantom losses and the repair alerts fire on healthy fabrics. An ACK answers
	// the question (a cache holds the frame, so the flow lost it): the entry then
	// stops being speculative, is booked detected, and is repaired or booked
	// unrecovered like any other gap (confirmProbe).
	speculative bool
	// probe marks an entry a tail probe opened, speculative or confirmed, so its
	// recovery is counted as a probe's.
	probe bool
	// owner is copied from the flow at registration so the dispatch goroutine
	// (which works on a shallow copy of this entry, outside the lock) knows which
	// worker to re-inject the unicast retransmit into.
	owner int
	// retiredReturn marks that a unicast return for this gap was the retired
	// numbering's frame at its SeqNum, refused by ObserveFrom. The NACK
	// exchange then escalates as on a MISS instead of closing the gap. Only
	// that exchange sees it: one exchange per gap is in flight (inFlight).
	retiredReturn bool
	// inFlight marks a pending entry with a NACK exchange queued or running.
	// The sweep dispatches it again only once that exchange ends, however
	// late its dispatch ran: one exchange per gap at a time.
	inFlight bool
	// stored, on an exchange's copy, is the pending entry it was copied from,
	// so the exchange's end releases that entry and no other. Dereferenced
	// only under t.mu.
	stored *gapEntry
}

// Tracker is the gap state machine. Construct with [New] and call [Start] to
// begin background GC and NACK dispatch.
type Tracker struct {
	cfg           TrackerConfig
	iface         *net.Interface
	rec           *metrics.Recorder
	log           *slog.Logger
	registry      *discovery.Registry
	respTimeout   time.Duration // deadline for ACK/MISS response (default 300ms)
	maxConcurrent int           // semaphore bound for concurrent sendNACK goroutines

	// recoverFn re-injects a frame returned by a retry endpoint over the
	// unicast NACK return channel back into the listener pipeline (set via
	// SetRecoverFunc). nil disables unicast recovery (multicast-only repair).
	// It is the fallback for gaps whose observing worker is unknown; a
	// single-worker embedder can set only this.
	//
	// recovers holds the same callback per listener worker, indexed by worker
	// id (set via RegisterRecover). A multi-worker listener must register per
	// worker rather than set one global callback: reassembly is per-worker
	// state, so the recovered frame has exactly one correct destination, the
	// worker that observed the flow.
	//
	// Both are guarded by mu. They are written at wiring time and read once per
	// NACK dispatch, so the lock costs nothing, and it is what makes the wiring
	// safe AFTER Start, which is the order both listener binaries actually use
	// (the workers that own the callbacks are built well after the tracker is
	// started).
	recoverFn func(raw []byte) bool
	recovers  []func(raw []byte) bool

	// nackSrc is the source address the NACK socket binds to (set via
	// SetNACKSource). Empty = wildcard (kernel picks per-route). Set this to a
	// globally routable address on a tunnelled fabric so the retry's unicast
	// return traffic routes back to this node.
	nackSrc string
	// seeds is the static retry-endpoint list, retained so SetNACKSource can
	// re-order it once this node's own address is known.
	seeds []string

	mu           sync.Mutex
	flows        map[uint64]*flowState // keyed by hashKey
	flowsRefused uint64                // new flows skipped at MaxFlows (flood guard); under mu
	pendingTotal int                   // gaps pending across all flows; under mu, changed only by addPending/delPending

	// nackQueue receives gap entries ready for NACK dispatch.
	nackQueue chan *gapEntry

	// sem bounds concurrent sendNACK goroutines.
	sem chan struct{}
}

// demoteSelf moves this node's OWN retry endpoint to the END of the seed list.
// A retry co-located with the listener sits behind the SAME link and therefore
// missed exactly the frames the listener missed: it cannot repair link loss,
// only the listener's own local drops (socket overflow, where the separate retry
// process did receive). The tracker escalates ONE endpoint per retry with
// backoff, so leaving self first spends a gap's whole retry budget on the one
// endpoint guaranteed not to help, and the remote caches that DO hold the frames
// are reached only after the gap expires. Demoting rather than removing keeps
// the local-drop repair case, as a last resort.
func demoteSelf(endpoints []string, selfAddr string) []string {
	if selfAddr == "" || len(endpoints) < 2 {
		return endpoints
	}
	remote := make([]string, 0, len(endpoints))
	var self []string
	for _, ep := range endpoints {
		host, _, err := net.SplitHostPort(ep)
		if err == nil && sameHost(host, selfAddr) {
			self = append(self, ep)
			continue
		}
		remote = append(remote, ep)
	}
	return append(remote, self...)
}

// sameHost compares address literals, tolerating brackets and differing textual
// forms of the same IPv6 address.
func sameHost(a, b string) bool {
	ia, ib := net.ParseIP(strings.Trim(a, "[]")), net.ParseIP(strings.Trim(b, "[]"))
	if ia != nil && ib != nil {
		return ia.Equal(ib)
	}
	return strings.EqualFold(strings.Trim(a, "[]"), strings.Trim(b, "[]"))
}

// New constructs a Tracker. retryEndpoints is the static seed list.
// registry is the dynamic endpoint registry from beacon discovery (may be nil
// to use only static seeds). iface is reserved for future multicast NACK send.
func New(cfg TrackerConfig, retryEndpoints []string, iface *net.Interface, rec *metrics.Recorder, registry *discovery.Registry) *Tracker {
	const defaultMaxConcurrent = 64
	const defaultRespTimeout = 300 * time.Millisecond
	const defaultBackoffBase = 500 * time.Millisecond

	if registry == nil {
		registry = discovery.NewRegistry()
	}
	if len(retryEndpoints) > 0 {
		registry.Seed(retryEndpoints)
	}
	// Guard against a zero base, which would make every backoff zero and spin
	// the gap through the dispatch queue without pause.
	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = defaultBackoffBase
	}

	return &Tracker{
		cfg:           cfg,
		seeds:         retryEndpoints,
		iface:         iface,
		rec:           rec,
		log:           slog.Default().With("component", "nack"),
		registry:      registry,
		respTimeout:   defaultRespTimeout,
		maxConcurrent: defaultMaxConcurrent,
		flows:         make(map[uint64]*flowState),
		nackQueue:     make(chan *gapEntry, 4096),
		sem:           make(chan struct{}, defaultMaxConcurrent),
	}
}

// SetRecoverFunc registers the callback that re-injects a frame returned by a
// retry endpoint over the unicast NACK return channel. When set, sendNACK
// drains any data frame the retry unicasts back on the NACK socket and re-feeds
// it through the listener pipeline (the gap is then auto-filled by Observe).
// Typically wired to (*listener.Worker).Reinject.
//
// Use RegisterRecover instead when the listener runs more than one worker: this
// callback cannot express which worker owns a flow, and feeding a recovered
// fragment to the wrong worker's reassembly buffer strands it.
// Safe to call after Start.
func (t *Tracker) SetRecoverFunc(f func(raw []byte) bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.recoverFn = f
}

// RegisterRecover binds worker id's re-injection callback (typically
// (*listener.Worker).Reinject). A unicast retransmit is delivered to the worker
// that observed the gap's flow, so per-worker reassembly and per-worker egress
// see the recovered frame exactly as if it had arrived on that worker's socket.
//
// Registering is what makes unicast recovery live at all: with no callback for a
// gap, the drained data frame has nowhere to go, so it is dropped and the gap is
// booked UNRECOVERED rather than cancelled, the loss stays visible instead of
// being papered over by an ACK that promised a frame the listener discarded.
// Safe to call after Start.
func (t *Tracker) RegisterRecover(id int, f func(raw []byte) bool) {
	if id < 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for len(t.recovers) <= id {
		t.recovers = append(t.recovers, nil)
	}
	t.recovers[id] = f
}

// recoverFor resolves the re-injection callback for a gap: the owning worker's,
// falling back to the global one. nil means unicast recovery is unavailable for
// this gap. Must NOT be called with t.mu held.
func (t *Tracker) recoverFor(e *gapEntry) func(raw []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e.owner >= 0 && e.owner < len(t.recovers) {
		if f := t.recovers[e.owner]; f != nil {
			return f
		}
	}
	return t.recoverFn
}

// FlowCount returns the number of tracked per-source flows (diagnostics/tests).
func (t *Tracker) FlowCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.flows)
}

// FlowsRefused returns the cumulative count of new flows skipped at MaxFlows (the flood
// guard), a non-zero value signals sustained source-flood pressure.
func (t *Tracker) FlowsRefused() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.flowsRefused
}

// SetNACKSource binds the NACK socket to a specific source address so NACKs and
// the retry's unicast return traffic use a globally routable identity. Leave
// unset (empty) to let the kernel pick the source per-route.
func (t *Tracker) SetNACKSource(addr string) {
	t.nackSrc = addr
	// Re-seed with self demoted now that this node's own address is known (the
	// downstream embedders call this AFTER New).
	if len(t.seeds) > 0 && t.registry != nil {
		t.registry.Seed(demoteSelf(t.seeds, addr))
	}
}

// Observe is called by the listener worker on every BRC-124/BRC-128 frame.
// It detects gaps by comparing seqNum against the last known seqNum for the
// flow identified by hashKey. seqNum == 0 means the proxy has not stamped the
// frame; it is ignored.
//
// Each distinct hashKey represents one flow (sender × group × subtree).
// Gaps are detected when seqNum > lastSeqNum+1 for the same flow.
//
// Processing steps:
//  1. Skip unstamped frames (seqNum == 0).
//  2. Look up (or create) the flowState for hashKey.
//  3. Auto-fill: if seqNum matches a pending gap, close it.
//  4. Ignore: seqNum <= lastSeqNum (duplicate or old retransmit).
//  5. Contiguous: seqNum == lastSeqNum+1 → advance.
//  6. Gap: seqNum > lastSeqNum+1 → register each missing seqNum; a jump of
//     more than MaxForwardJump is an emitter change and re-baselines instead.
//
// Gaps it registers carry no worker ownership, so their unicast repairs fall
// back to SetRecoverFunc. Multi-worker listeners must call ObserveFrom.
func (t *Tracker) Observe(groupIdx uint32, subtreeID [32]byte, hashKey, seqNum uint64, txid [32]byte, source net.IP) {
	t.ObserveFrom(ownerUnknown, groupIdx, subtreeID, hashKey, seqNum, txid, source)
}

// ObserveFrom is Observe, told which listener worker is calling. The worker id
// is recorded on the flow and copied onto every gap it registers, so a unicast
// retransmit is re-injected into the worker that holds the flow's reassembly
// state and per-flow sequence position.
//
// txid is the frame's identity: its TxID or ContentID (a fragment's object's,
// so a reassembled object observed at its first fragment's SeqNum matches
// it), a bundle's first member TxID, the SubtreeID for subtree data (the flow
// is that subtree), or zero when it has none. It tells a retransmit of an
// early frame from a restarted emitter's new frame at the same SeqNum (see
// Step 4).
func (t *Tracker) ObserveFrom(owner int, groupIdx uint32, subtreeID [32]byte, hashKey, seqNum uint64, txid [32]byte, source net.IP) {
	if seqNum == 0 {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()

	fs, ok := t.flows[hashKey]
	if !ok {
		// Flood guard: at the cap, do NOT create a new flow, the frame still forwards
		// (the caller egresses independently), only gap/NACK recovery is skipped for this
		// source until an idle flow ages out and frees a slot.
		if t.cfg.MaxFlows > 0 && len(t.flows) >= t.cfg.MaxFlows {
			t.flowsRefused++
			if t.rec != nil {
				t.rec.FlowsRefused(flowLabel(groupIdx))
			}
			return
		}
		fs = &flowState{
			groupIdx:  groupIdx,
			subtreeID: subtreeID,
			flowType:  flowLabel(groupIdx),
			pending:   make(map[uint64]*gapEntry),
			owner:     ownerUnknown,
		}
		t.flows[hashKey] = fs
	}
	// A frame of the numbering the last restart retired is a retransmit, for
	// a gap from before the restart, wherever it lands. It must not count for
	// this numbering at all: no fill, no late fill, no advance, no gaps, no
	// identity recorded, and no sign of life: it does not re-stamp the flow's
	// worker, refresh its idle clock or reset its probe misses, so a cache
	// that keeps answering with it cannot keep an idle flow probing or
	// allocated. Filling or advancing would leave this numbering's own frame
	// at that SeqNum to arrive as a duplicate and go unrecorded, so a later
	// retransmit of it would find nothing to compare with and fall back to
	// the emitter's address. A gap pending there stays pending for this
	// numbering's frame, and a unicast return of the retired frame for it is
	// marked so the NACK exchange escalates instead of closing the gap. A
	// tail probe it answers learns nothing about this numbering: a MISS,
	// unless a successor frame already proved the loss (registerGaps then
	// made it an ordinary gap).
	if fs.retiredReplay(seqNum, txid) {
		if e, found := fs.pending[seqNum]; found {
			switch {
			case e.speculative:
				t.delPending(fs, seqNum)
				t.missProbe(fs, seqNum)
			case source == nil:
				e.retiredReturn = true
			}
		}
		fs.noteReplay(source)
		return
	}

	if owner != ownerUnknown {
		fs.owner = owner
	}
	elapsed := now.Sub(fs.lastSeen)
	fs.lastSeen = now
	// Traffic resumed: a flow previously confirmed idle becomes eligible to probe
	// its next tail. Without this reset, a flow that goes quiet once would never
	// be probed again for the rest of its life.
	fs.probeMisses = 0
	// fs.source is the flow's emitter, the datagram source of the frames that
	// advance its stream (see noteAdvance). A retransmit, a multicast repair or
	// a recovered frame re-injected with no source, fills or repeats the flow's
	// past and keeps the emitter (see noteReplay).

	// A frame for a gap already given up on: the hole closed after all. Book
	// it so unrecovered minus late-filled reads as real loss. It is a
	// retransmit, so step 4 never reads it as a restart.
	late := t.noteLateFill(fs, seqNum)

	// Step 3: auto-fill, close any pending gap whose seqNum matches.
	filled := false
	if e, found := fs.pending[seqNum]; found {
		filled = true
		t.delPending(fs, seqNum)
		t.bookFill(fs, e)
		fs.noteFrame(seqNum, txid)
		fs.noteReplay(source)
		// A repair that does not advance the stream is now fully handled. It
		// must NOT fall through to step 4: a repaired early-flow seqNum (≤ the
		// reset threshold) otherwise reads as a proxy restart, flushing every
		// other pending gap to unrecovered and re-baselining the flow to the
		// repair's seqNum: from where the next wire frame's "jump" triggers
		// the emitter-change path and NACKs a tail of already-received frames.
		if seqNum <= fs.lastSeqNum {
			return
		}
		// A filled PROBE can sit beyond lastSeqNum; fall through so steps 5/6
		// advance the stream.
	}

	if fs.lastSeqNum == 0 {
		// First frame for this flow.
		fs.lastSeqNum = seqNum
		fs.noteFrame(seqNum, txid)
		fs.noteAdvance(source)
		return
	}

	if seqNum <= fs.lastSeqNum {
		// Step 4: duplicate, old retransmit, or proxy restart.
		// Detect a proxy restart: SeqNum rolled back to a very small value on an
		// established flow (lastSeqNum significantly higher). Reset the flow so
		// the restarted proxy's sequence stream is tracked from scratch.
		threshold := t.cfg.SeqResetThreshold
		if threshold == 0 {
			threshold = 100
		}
		// A restart is a NEW frame at an old number, sent live: a retransmit
		// of an early frame, for this listener or another, is the same frame
		// again, whatever address it comes from. restarted compares the two,
		// and falls back to the emitter's address only when there is nothing
		// to compare. A recovered frame re-injected off the unicast NACK
		// channel carries no source (see Worker.Reinject) and a late fill
		// answers a gap this flow registered: both are retransmits and never
		// reset the flow.
		if source != nil && !late && seqNum <= threshold && fs.lastSeqNum > threshold && fs.restarted(seqNum, txid, source) {
			// Proxy restarted: evict any pending gaps (unrecoverable now) and
			// reset the flow counter.
			for seq, e := range fs.pending {
				// gaps from the previous proxy lifetime: unrecoverable now
				if !e.speculative {
					t.bookAbandon(fs, seq, e.source, "restart")
				}
			}
			t.pendingTotal -= len(fs.pending)
			fs.pending = make(map[uint64]*gapEntry)
			fs.probing = 0 // any in-flight probe went with the pending set
			fs.lastSeqNum = seqNum
			// A new numbering: the old one's early frames are retired, still
			// recognized as retransmits, and the source that restarted it is
			// its emitter.
			fs.retired, fs.early = fs.early, nil
			fs.noteFrame(seqNum, txid)
			fs.source, fs.candidate, fs.candidateRun = source, nil, 0
			return
		}
		if late {
			fs.noteFrame(seqNum, txid)
		}
		fs.noteReplay(source)
		return
	}

	// The frame advances the stream (steps 5 and 6). Its source counts toward
	// the emitter unless it is a retransmit: a probe a retransmit answered (a
	// fill, noted as a replay above) or a late fill (a confirmed tail probe
	// given up on, say), which is a replay too.
	if !filled {
		fs.noteFrame(seqNum, txid)
		if late {
			fs.noteReplay(source)
		} else {
			fs.noteAdvance(source)
		}
	}

	if seqNum == fs.lastSeqNum+1 {
		// Step 5: contiguous, update the inter-arrival estimate (the emitter-change
		// discriminator's rate input). EWMA α=1/8, integer-friendly.
		if elapsed > 0 {
			if fs.ewmaIPG == 0 {
				fs.ewmaIPG = elapsed
			} else {
				fs.ewmaIPG += (elapsed - fs.ewmaIPG) / 8
			}
		}
		fs.lastSeqNum = seqNum
		fs.contiguous++
		fs.samples++
		return
	}

	// Step 6: a forward jump. BRC-124 (§SeqNum) and BRC-126 (§Motivation) define
	// a gap as any advance of more than 1 on a flow, BRC-130 makes every fragment
	// recoverable on its own, and BRC-148 requires a plane listener to recover
	// gaps by NACK. So a jump is loss to repair unless it cannot be one.
	//
	// The jump that is not loss is an emitter change. The HashKey hashes the
	// ingress source, not the stamping proxy, so a submitter that fails over
	// between long-lived proxies keeps its HashKey while the new proxy's counter
	// for it can sit anywhere. Nothing on the wire names the stamping proxy: the
	// datagram's source is the emitter, which on a spine fabric is a relay that
	// carries the ingress numbering through unchanged, so a source change says
	// nothing about the numbering. Only the size of the jump can tell: a jump
	// beyond MaxForwardJump re-baselines, and every jump within it is registered
	// in full.
	//
	// The flow's rate is deliberately not consulted. It is measured here, after
	// the receive batch and its queue, so it is the listener's processing cadence,
	// not the sender's. When the receiver falls behind, the condition that
	// overflows a NIC ring or a socket, the frames on either side of a lost burst
	// are processed back to back, the elapsed time across the jump reads as
	// nothing, and a rate test calls every such burst an emitter change and drops
	// it with no NACK.
	missing := seqNum - fs.lastSeqNum - 1
	if missing > t.maxForwardJump() {
		t.rebaseline(fs, hashKey, groupIdx, subtreeID, seqNum, missing, elapsed, source, now)
		return
	}
	t.registerGaps(fs, hashKey, groupIdx, subtreeID, fs.lastSeqNum+1, seqNum, source, now)
	fs.lastSeqNum = seqNum
	fs.contiguous = 0 // a real gap breaks the contiguous run
}

// maxForwardJump is the configured MaxForwardJump or its default.
func (t *Tracker) maxForwardJump() uint64 {
	if t.cfg.MaxForwardJump > 0 {
		return t.cfg.MaxForwardJump
	}
	return defaultMaxForwardJump
}

// maxPendingPerFlow is the configured MaxPendingPerFlow or its default.
func (t *Tracker) maxPendingPerFlow() int {
	if t.cfg.MaxPendingPerFlow > 0 {
		return t.cfg.MaxPendingPerFlow
	}
	return defaultPendingFactor * int(min(t.maxForwardJump(), 1<<24))
}

// addPending holds e as a pending gap on fs. Caller holds t.mu.
func (t *Tracker) addPending(fs *flowState, seq uint64, e *gapEntry) {
	if _, exists := fs.pending[seq]; !exists {
		t.pendingTotal++
	}
	fs.pending[seq] = e
}

// delPending drops seq from fs's pending gaps. Caller holds t.mu.
func (t *Tracker) delPending(fs *flowState, seq uint64) {
	if _, exists := fs.pending[seq]; exists {
		delete(fs.pending, seq)
		t.pendingTotal--
	}
}

// pendingRoom is how many more gaps the tracker-wide bound admits. Caller
// holds t.mu.
func (t *Tracker) pendingRoom() int {
	if t.cfg.MaxPendingTotal <= 0 {
		return math.MaxInt
	}
	return max(t.cfg.MaxPendingTotal-t.pendingTotal, 0)
}

// registerGaps registers every SeqNum in [from, to) not already pending on fs
// as a gap to NACK. Past MaxPendingPerFlow the rest are booked detected and
// unrecovered (reason "capacity") rather than held, so the loss stays on the
// books while the table stays bounded. Caller holds t.mu.
//
// It runs under the tracker's lock, which every worker's Observe takes, so a
// burst is registered in one allocation and one metric add, not one of each
// per gap.
func (t *Tracker) registerGaps(fs *flowState, hashKey uint64, groupIdx uint32, subtreeID [32]byte, from, to uint64, source net.IP, now time.Time) {
	limit := t.maxPendingPerFlow()
	room := uint64(max(min(limit-len(fs.pending), t.pendingRoom()), 0))
	// At most min(span, room) entries are registered, so the slab never grows
	// and the pointers into it stay valid.
	slab := make([]gapEntry, 0, min(to-from, room))
	detected := 0
	for m := from; m < to; m++ {
		if e, exists := fs.pending[m]; exists {
			// A tail probe a later frame has now proved lost: an ordinary gap
			// from here on, booked detected once, as confirmProbe would. A
			// MISS then escalates and a retired frame leaves it pending. It is
			// booked under the source the probe was opened for (e.source), as
			// its fill or abandonment will be, not the frame that proved it.
			if e.speculative {
				e.speculative = false
				if t.rec != nil {
					t.rec.GapDetected(fs.flowType, srcStr(e.source))
				}
			}
			continue
		}
		detected++
		if len(fs.pending) >= limit || t.pendingRoom() == 0 {
			t.bookAbandon(fs, m, source, "capacity")
			continue
		}
		jitter := time.Duration(rand.Int64N(int64(t.cfg.JitterMax) + 1))
		slab = append(slab, gapEntry{
			hashKey:     hashKey,
			seqNum:      m,
			groupIdx:    groupIdx,
			subtreeID:   subtreeID,
			source:      source,
			nextAttempt: now.Add(jitter),
			deadline:    now.Add(t.cfg.GapTTL),
			owner:       fs.owner,
		})
		t.addPending(fs, m, &slab[len(slab)-1])
	}
	if t.rec != nil {
		t.rec.GapsDetected(fs.flowType, srcStr(source), detected)
	}
}

// rebaseline moves fs past a jump too large to be loss: an emitter change
// (see Step 6 of ObserveFrom). Caller holds t.mu.
//
// Gaps already pending stay pending. They were registered against frames the
// previous emitter did number, which the retry caches hold under the same
// HashKey and SeqNum, so they are repaired or booked unrecovered like any
// other gap; dropping them here lost them with no NACK and no count.
//
// The jump itself is not registered, except its transition tail. The jump is
// the two emitters' divergent counters, but a real transition outage of
// `elapsed` still lost about elapsed/ewmaIPG frames, which the new emitter
// stamped just before seqNum and holds in its retry cache. That tail is
// NACKed, bounded by the jump and by MaxForwardJump, once the rate estimate
// is settled enough to size it.
func (t *Tracker) rebaseline(fs *flowState, hashKey uint64, groupIdx uint32, subtreeID [32]byte, seqNum, missing uint64, elapsed time.Duration, source net.IP, now time.Time) {
	if fs.ewmaIPG > 0 && fs.contiguous >= minContiguousForRecover {
		tail := min(uint64(elapsed/fs.ewmaIPG), missing, t.maxForwardJump())
		t.registerGaps(fs, hashKey, groupIdx, subtreeID, seqNum-tail, seqNum, source, now)
	}
	fs.lastSeqNum = seqNum
	fs.ewmaIPG = 0    // new emitter, new cadence: re-learn
	fs.contiguous = 0 // rate estimate is stale across the emitter change
	fs.samples = 0
	if t.rec != nil {
		t.rec.SeqRebaselined(fs.flowType, srcStr(fs.source))
	}
}

// bookFill records the metrics for a pending entry being closed, whatever path
// closed it (ACK response, auto-fill in Observe, or out-of-band Fill).
//
// A recovered PROBE is booked as detected AND suppressed at the same instant:
// detection is deliberately never booked at probe issue, so a MISS leaves no
// phantom loss behind, which means success is the only place the real loss it
// uncovered can be counted. Every fill path must go through here, an earlier
// version accounted only in the ACK path, so a probe whose frame returned via the
// DATA path incremented suppressed without detected and drove the repair ratio
// above 1.0. A probe an ACK already confirmed was booked detected then
// (confirmProbe), so here it counts only as a recovered probe and a fill.
// Caller must hold t.mu.
func (t *Tracker) bookFill(fs *flowState, e *gapEntry) {
	if fs.probing == e.seqNum {
		fs.probing = 0
	}
	if e.probe {
		fs.probeMisses = 0
	}
	if t.rec == nil {
		return
	}
	// Under the source the gap was detected under (e.source), not the flow's
	// current one: after an emitter change a delayed fill would otherwise be
	// counted under the newer emitter, and the gap's detection and its fill
	// would carry different source labels.
	if e.probe {
		t.rec.TailProbeRecovered(fs.flowType, srcStr(e.source))
	}
	if e.speculative {
		t.rec.GapDetected(fs.flowType, srcStr(e.source))
	}
	t.rec.GapSuppressed(fs.flowType, srcStr(e.source))
}

// confirmProbe turns a tail probe an ACK answered into an ordinary gap: a
// cache holds the frame, so the flow lost it. It is booked detected now, and
// from here on a MISS escalates, an exhausted budget books it unrecovered and
// a fill books it repaired, exactly as for a gap a successor frame exposed.
// A no-op for an entry that is not a pending probe. Must NOT be called with
// t.mu held. It reports whether the probe was confirmed.
//
// After a restart, a probe of a SeqNum the retired numbering held is not
// confirmed: the cache may hold that numbering's frame, so its ACK says
// nothing about this one. The frame that comes back decides: this
// numbering's fills the probe (booked detected and repaired then), the
// retired one's answers it MISS (see ObserveFrom).
func (t *Tracker) confirmProbe(e *gapEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	fs, ok := t.flows[e.hashKey]
	if !ok {
		return false
	}
	pend, ok := exchangeEntry(fs, e)
	if !ok || !pend.speculative {
		return false
	}
	if _, retired := fs.retired.get(e.seqNum); retired {
		return false
	}
	pend.speculative = false
	if t.rec != nil {
		t.rec.GapDetected(fs.flowType, srcStr(pend.source))
	}
	return true
}

// RequestGaps registers explicit missing SeqNums on a flow and dispatches NACKs
// for them, for losses discovered by a means OTHER than a sequence discontinuity.
//
// The motivating case is an incomplete reassembly slot: fragments are cached and
// NACK-recoverable individually, but losing a trailing fragment loses the whole
// object with no successor frame to expose it, so without this the listener
// discards objects it could have asked for. These are REAL observed losses (the
// slot proves the object was in flight), so unlike a tail probe they are counted
// as detected gaps.
//
// Safe to call for a flow the tracker has never seen; it is created on demand.
//
// Gaps it registers carry no worker ownership. Use RequestGapsFrom from a
// multi-worker listener so the recovered fragments return to the reassembly
// buffer that is missing them.
func (t *Tracker) RequestGaps(hashKey uint64, groupIdx uint32, subtreeID [32]byte, seqs []uint64) {
	t.RequestGapsFrom(ownerUnknown, hashKey, groupIdx, subtreeID, seqs)
}

// RequestGapsFrom is RequestGaps, told which listener worker discovered the
// loss. The caller is that worker's reassembly buffer, and it is the only
// buffer holding the object's other fragments, so the recovered fragment must
// come back to it.
func (t *Tracker) RequestGapsFrom(owner int, hashKey uint64, groupIdx uint32, subtreeID [32]byte, seqs []uint64) {
	if len(seqs) == 0 {
		return
	}
	t.mu.Lock()
	now := time.Now()
	fs, ok := t.flows[hashKey]
	if !ok {
		if t.cfg.MaxFlows > 0 && len(t.flows) >= t.cfg.MaxFlows {
			t.mu.Unlock()
			return
		}
		fs = &flowState{
			groupIdx:  groupIdx,
			subtreeID: subtreeID,
			flowType:  flowLabel(groupIdx),
			pending:   make(map[uint64]*gapEntry),
			lastSeen:  now,
			owner:     ownerUnknown,
		}
		t.flows[hashKey] = fs
	}
	if owner != ownerUnknown {
		fs.owner = owner
	}
	queued := make([]*gapEntry, 0, len(seqs))
	for _, seq := range seqs {
		if p, exists := fs.pending[seq]; exists {
			// A tail probe this proves lost: an ordinary gap from here on,
			// booked detected once, under its own source (see registerGaps).
			if p.speculative {
				p.speculative = false
				if t.rec != nil {
					t.rec.GapDetected(fs.flowType, srcStr(p.source))
				}
			}
			continue
		}
		jitter := time.Duration(rand.Int64N(int64(t.cfg.JitterMax) + 1))
		e := &gapEntry{
			hashKey:     hashKey,
			seqNum:      seq,
			groupIdx:    groupIdx,
			subtreeID:   subtreeID,
			source:      fs.source,
			nextAttempt: now.Add(jitter),
			deadline:    now.Add(t.cfg.GapTTL),
			owner:       fs.owner,
		}
		if t.rec != nil {
			t.rec.GapDetected(fs.flowType, srcStr(fs.source))
		}
		if t.pendingRoom() == 0 {
			t.bookAbandon(fs, seq, fs.source, "capacity")
			continue
		}
		t.addPending(fs, seq, e)
		t.beginExchange(e)
		cp := *e
		cp.stored = e
		queued = append(queued, &cp)
	}
	t.mu.Unlock()

	// Enqueue outside the lock; a full queue simply defers to the next sweep,
	// which will pick these up via their nextAttempt once released.
	for i, e := range queued {
		select {
		case t.nackQueue <- e:
		default:
			for _, rest := range queued[i:] {
				t.endExchange(rest)
			}
			return
		}
	}
}

// Fill cancels a pending gap when a retransmitted frame arrives out-of-band
// and the caller has (hashKey, seqNum) but not the full frame. Observe handles
// the same fill check automatically when the retransmit is processed normally.
func (t *Tracker) Fill(hashKey, seqNum uint64) {
	if seqNum == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if fs, ok := t.flows[hashKey]; ok {
		if e, found := fs.pending[seqNum]; found {
			t.delPending(fs, seqNum)
			t.bookFill(fs, e)
			return
		}
		t.noteLateFill(fs, seqNum)
	}
}

// Start launches the background NACK dispatch loop and GC sweeper.
// It returns when ctx is cancelled.
func (t *Tracker) Start(ctx context.Context) {
	go t.dispatchLoop(ctx)
	go t.gcLoop(ctx)
}

// gcLoop scans pending gaps on a regular interval, evicts expired entries,
// and enqueues entries whose nextAttempt has passed.
func (t *Tracker) gcLoop(ctx context.Context) {
	timer := time.NewTimer(sweepInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			start := time.Now()
			t.sweepOnce(now)
			timer.Reset(nextSweep(time.Since(start)))
		}
	}
}

const (
	// sweepInterval is how often the pending gaps are swept when a sweep is
	// cheap.
	sweepInterval = 100 * time.Millisecond
	// sweepShare bounds a sweep to this fraction of the time: the next one
	// starts no sooner than the last one's duration divided by it.
	sweepShare = 0.1
	// maxSweepInterval bounds how far a slow sweep stretches the interval,
	// so evictions and NACK scheduling never wait longer than this.
	maxSweepInterval = time.Second
)

// nextSweep is the wait before the next sweep, given how long the last one
// took.
//
// A sweep walks every pending gap under the lock every receive worker takes
// for each frame it observes. With few gaps that is microseconds. With a
// burst of loss it is not: at a hundred thousand pending gaps a sweep runs
// for milliseconds, and ten of them a second keep the receive path waiting
// on the lock for a large part of the time, which fills the socket buffer
// and makes more gaps. So the interval stretches
// with the sweep's own cost, holding it to sweepShare of the time, up to
// maxSweepInterval. Under such a burst the NACK queue is full anyway, so the
// repairs are not what waits.
func nextSweep(took time.Duration) time.Duration {
	next := time.Duration(float64(took) / sweepShare)
	if next < sweepInterval {
		return sweepInterval
	}
	if next > maxSweepInterval {
		return maxSweepInterval
	}
	return next
}

func (t *Tracker) sweepOnce(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	queueFull := false // the NACK queue refused a gap in this sweep

	flowTTL := t.cfg.TailTTL
	if flowTTL <= 0 {
		flowTTL = t.cfg.GapTTL
	}

	for hk, fs := range t.flows {
		for seq, at := range fs.abandoned {
			if now.Sub(at) > abandonedTTL {
				delete(fs.abandoned, seq)
			}
		}
		for seq, e := range fs.pending {
			if now.After(e.deadline) {
				t.delPending(fs, seq)
				// An unanswered PROBE is not a lost frame: it is an unanswered
				// question. Counting it as unrecovered would manufacture loss on
				// every quiet flow and make the repair-ratio alerts unusable.
				// A probe an ACK confirmed is a lost frame, and is booked so.
				if e.speculative {
					t.retireProbe(fs, seq)
				} else {
					t.clearProbing(fs, seq)
					t.bookAbandon(fs, seq, e.source, "ttl")
				}
				t.log.Debug("gap evicted (TTL)",
					"hash_key", hk,
					"seq_num", e.seqNum,
					"speculative", e.speculative,
				)
				continue
			}
			if e.failRounds >= t.cfg.MaxRetries {
				t.delPending(fs, seq)
				if e.speculative {
					t.retireProbe(fs, seq)
				} else {
					t.clearProbing(fs, seq)
					t.bookAbandon(fs, seq, e.source, "retries")
				}
				t.log.Debug("gap evicted (retries)",
					"hash_key", hk,
					"seq_num", e.seqNum,
					"speculative", e.speculative,
				)
				continue
			}
			// Once the NACK queue has refused a gap, the rest of this sweep
			// leaves due gaps due: the senders that would make room mostly wait
			// on this lock to book their results, and offering each of a
			// burst's gaps to a full queue was a copy and a failed send per
			// gap, every sweep.
			if !queueFull && !e.inFlight && now.After(e.nextAttempt) {
				// Stamp nextAttempt before copying, and mark the entry in
				// flight: a dispatch that waits for a sendNACK slot can start
				// after nextAttempt has passed, and a second exchange for the
				// same gap must not start beside it.
				e.nextAttempt = now.Add(t.respTimeout + 100*time.Millisecond)
				t.beginExchange(e)
				entry := *e // shallow copy to avoid races
				entry.stored = e
				select {
				case t.nackQueue <- &entry:
				default:
					// Queue full: reset so this gap is retried next tick.
					e.nextAttempt = now
					e.inFlight = false
					queueFull = true
				}
			}
		}

		// Tail probe: a flow with no pending gaps that has gone abnormally quiet
		// may be sitting on a lost tail that no successor frame will ever reveal.
		if len(fs.pending) == 0 {
			t.maybeProbeTail(hk, fs, now)
		}

		// Evict idle flows with no pending gaps.
		if len(fs.pending) == 0 && now.Sub(fs.lastSeen) > flowTTL {
			delete(t.flows, hk)
		}
	}
}

// maybeProbeTail issues a speculative NACK for the next expected SeqNum when a
// flow has been quiet for materially longer than its own established rhythm.
// Caller must hold t.mu.
//
// The idle threshold is derived from the flow's OWN smoothed inter-arrival
// (ewmaIPG) rather than a fixed timeout, because a "long silence" means nothing
// in absolute terms: 200ms is unremarkable on a 1-per-second flow and a total
// stall on a 10k/s one. That is also why the probe waits for the estimate to
// settle (minContiguousForRecover samples): until it has, silence cannot be
// distinguished from an unestablished rate. The gate counts the estimate's
// samples, not the contiguous run the re-baseline path uses: a gap shortly
// before the flow went quiet leaves the estimate intact, and gating on the run
// left exactly those tails unprobed (at 5% loss more than half of all flows
// end within 16 frames of a gap, so a lost final frame was never asked for).
func (t *Tracker) maybeProbeTail(hashKey uint64, fs *flowState, now time.Time) {
	if !t.cfg.TailProbe || fs.probing != 0 {
		return
	}
	// An unsettled rate estimate cannot tell an abnormal silence from a normal one.
	if fs.ewmaIPG <= 0 || fs.samples < minContiguousForRecover {
		return
	}
	maxMisses := t.cfg.TailProbeMaxMisses
	if maxMisses <= 0 {
		maxMisses = defaultTailProbeMaxMisses
	}
	// Confirmed idle: stop asking until the sender speaks again.
	if fs.probeMisses >= maxMisses {
		return
	}
	factor := t.cfg.TailProbeIdleFactor
	if factor <= 0 {
		factor = defaultTailProbeIdleFactor
	}
	minIdle := t.cfg.TailProbeMinIdle
	if minIdle <= 0 {
		minIdle = defaultTailProbeMinIdle
	}
	threshold := time.Duration(float64(fs.ewmaIPG) * factor)
	if threshold < minIdle {
		threshold = minIdle
	}
	if now.Sub(fs.lastSeen) < threshold {
		return
	}

	seq := fs.lastSeqNum + 1
	// A probe a cache confirmed and the repair then failed was booked
	// unrecovered when it was given up on: asking again would book the same
	// loss again on every idle period.
	if _, given := fs.abandoned[seq]; given {
		return
	}
	// A full table keeps its room for observed loss.
	if t.pendingRoom() == 0 {
		return
	}
	fs.probing = seq
	e := &gapEntry{
		hashKey:     hashKey,
		seqNum:      seq,
		groupIdx:    fs.groupIdx,
		subtreeID:   fs.subtreeID,
		source:      fs.source,
		nextAttempt: now,
		// A probe gets the ordinary gap lifetime: if it turns out to be a real
		// loss it should be retried like any other.
		deadline:    now.Add(t.cfg.GapTTL),
		speculative: true,
		probe:       true,
		owner:       fs.owner,
	}
	t.addPending(fs, seq, e)
	if t.rec != nil {
		t.rec.TailProbeSent(flowLabel(fs.groupIdx), srcStr(fs.source))
	}
	t.log.Debug("tail probe issued",
		"hash_key", hashKey, "seq_num", seq,
		"idle", now.Sub(fs.lastSeen), "ewma_ipg", fs.ewmaIPG)

	t.beginExchange(e)
	entry := *e
	entry.stored = e
	select {
	case t.nackQueue <- &entry:
	default:
		// Queue full: drop the probe entirely rather than let speculative work
		// displace real gap recovery. It will be reconsidered next sweep.
		t.delPending(fs, seq)
		fs.probing = 0
	}
}

// beginExchange marks e, a pending entry, as having a NACK exchange in
// flight, with no result from an earlier exchange left on it. Caller holds
// t.mu.
func (t *Tracker) beginExchange(e *gapEntry) {
	e.inFlight = true
	e.retiredReturn = false
}

// exchangeEntry returns the pending entry an exchange's copy e acts on: the
// one stored at its SeqNum, and only while it is the entry e was taken from.
// An entry that replaced it at the same SeqNum (filled, then registered
// again) belongs to a later exchange, which this one must not touch: its
// MISS, ACK, rejection, timeout or fill would otherwise land on the new
// entry. A copy without a stored pointer acts on whatever is stored.
// Caller holds t.mu.
func exchangeEntry(fs *flowState, e *gapEntry) (*gapEntry, bool) {
	pend, ok := fs.pending[e.seqNum]
	if !ok || (e.stored != nil && pend != e.stored) {
		return nil, false
	}
	return pend, true
}

// endExchange releases the pending entry an exchange's copy e was taken
// from, once that exchange is over, so the sweep may dispatch it again. An
// entry that is gone, or was replaced at the same SeqNum, is left alone.
func (t *Tracker) endExchange(e *gapEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if fs, ok := t.flows[e.hashKey]; ok {
		if pend, found := fs.pending[e.seqNum]; found && pend == e.stored {
			pend.inFlight = false
			pend.retiredReturn = false
		}
	}
}

// retireProbe clears in-flight probe state for a flow and counts the attempt
// against the consecutive-miss budget. Caller must hold t.mu.
func (t *Tracker) retireProbe(fs *flowState, seq uint64) {
	t.clearProbing(fs, seq)
	fs.probeMisses++
}

// clearProbing ends the flow's in-flight probe when seq is it, so the flow can
// probe its next tail. Caller must hold t.mu.
func (t *Tracker) clearProbing(fs *flowState, seq uint64) {
	if fs.probing == seq {
		fs.probing = 0
	}
}

// probeMissed retires a tail probe that was answered MISS: the SeqNum was never
// emitted, so the flow was simply idle. No gap is recorded: nothing was lost.
// It reports false, retiring nothing, when the stored entry is no longer
// speculative (a later frame proved the loss): that MISS is an ordinary one.
func (t *Tracker) probeMissed(e *gapEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	fs, ok := t.flows[e.hashKey]
	if !ok {
		return true
	}
	pend, ok := exchangeEntry(fs, e)
	if !ok {
		return true
	}
	if !pend.speculative {
		return false
	}
	t.delPending(fs, e.seqNum)
	t.missProbe(fs, e.seqNum)
	return true
}

// missProbe books a probe of seq as answered MISS, once its pending entry is
// gone. Caller holds t.mu.
func (t *Tracker) missProbe(fs *flowState, seq uint64) {
	if fs.probing == seq {
		fs.probing = 0
	}
	fs.probeMisses++
	if t.rec != nil {
		t.rec.TailProbeMiss(flowLabel(fs.groupIdx), srcStr(fs.source))
	}
}

// dispatchLoop reads from nackQueue and launches bounded sendNACK goroutines.
func (t *Tracker) dispatchLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-t.nackQueue:
			select {
			case t.sem <- struct{}{}:
			case <-ctx.Done():
				t.endExchange(e)
				return
			}
			go func() {
				defer func() { <-t.sem }()
				t.sendNACK(e)
				t.endExchange(e)
			}()
		}
	}
}

// respBufSize holds a full BRC frame, so a unicast retransmit is not truncated.
const respBufSize = 65536

// respBufs lends sendNACK its response buffer.
var respBufs = sync.Pool{New: func() any { return new([respBufSize]byte) }}

// sendNACK dispatches a NACK to a retry endpoint, then waits for the frame
// and the ACK/MISS/THROTTLED response. Only the frame closes the gap: one
// returned on this socket is re-injected and closes it here, one sent on the
// data plane closes it in Observe. A MISS escalates; an ACK whose copy does
// not come back on this socket, or a timeout, counts a failed round with
// exponential backoff.
func (t *Tracker) sendNACK(e *gapEntry) {
	snap := t.registry.Snapshot()
	if len(snap) == 0 {
		return
	}

	// Clamp at the last (highest-tier) endpoint. Once we've escalated through
	// every tier, further attempts should stay at the deepest cache rather than
	// cycling back to lower-tier endpoints that have already returned MISS.
	idx := e.endpointIdx
	if idx >= len(snap) {
		idx = len(snap) - 1
	}
	endpoint := snap[idx]

	addr, err := net.ResolveUDPAddr("udp", endpoint.Addr)
	if err != nil {
		t.log.Warn("NACK: cannot resolve retry endpoint", "endpoint", endpoint.Addr, "err", err)
		t.advanceEndpoint(e, false, 0)
		return
	}

	// Ephemeral unconnected socket: accept ACK/MISS from any source address.
	// (Connected sockets filter by exact source; SLAAC addresses on the retry
	// endpoint would cause silent discard of ACK responses.)
	//
	// Bind to nackSrc when set so the NACK (and the retry's return traffic) uses
	// a globally routable identity. Otherwise the kernel picks a per-route
	// source: on a tunnelled fabric that is a point-to-point /127 tunnel inner
	// address, and the retry's reply (a unicast retransmit) is then misrouted
	// off the tunnel and lost.
	laddr := "[::]:0"
	if t.nackSrc != "" {
		laddr = "[" + t.nackSrc + "]:0"
	}
	conn, err := net.ListenPacket("udp", laddr)
	if err != nil {
		t.log.Warn("NACK: listen failed", "endpoint", endpoint.Addr, "err", err)
		t.advanceEndpoint(e, false, 0)
		return
	}
	defer func() { _ = conn.Close() }()

	var buf [NACKSize]byte
	Encode(&NACK{
		MsgType:   MsgTypeNACK,
		HashKey:   e.hashKey,
		StartSeq:  e.seqNum,
		EndSeq:    e.seqNum,
		SubtreeID: e.subtreeID,
	}, buf[:])
	if _, werr := conn.WriteTo(buf[:], addr); werr != nil {
		// A failed send is NOT a dispatched NACK: the tier was never asked.
		// Swallowing this is how a firewall EPERM on every remote endpoint
		// stayed invisible for the repair plane's entire life: dispatched
		// counted 3 per gap while 2 of 3 datagrams died in the sender's own
		// output hook, and the only surviving tier shared fate with the loss.
		// Count + log, then advance exactly like a timeout so the walk still
		// fails over toward tiers that might send.
		if t.rec != nil {
			t.rec.NACKSendError(endpoint.Addr)
		}
		t.log.Warn("NACK send failed", "endpoint", endpoint.Addr, "err", werr)
		t.advanceEndpoint(e, false, len(snap))
		return
	}

	if t.rec != nil {
		t.rec.NACKDispatched(flowLabel(e.groupIdx), srcStr(e.source))
	}
	t.log.Debug("NACK dispatched",
		"endpoint", endpoint.Addr,
		"tier", endpoint.Tier,
		"hash_key", e.hashKey,
		"seq_num", e.seqNum,
		"retry", e.retries+1,
	)

	// Drain the NACK socket until respTimeout. The retry endpoint may return up
	// to two datagrams: a unicast retransmit of the missing frame (the data
	// return channel) and a small ACK/MISS/THROTTLED control response: in
	// either order. A data frame is re-injected through the listener pipeline
	// (recoverFn), which repairs the gap for downstream consumers without any
	// client logic; the control response drives tier/backoff state. The buffer
	// is sized for a full BRC frame so a unicast retransmit is not truncated.
	deadline := time.Now().Add(t.respTimeout)
	// Borrowed, not declared here: a 64 KiB array on this goroutine escapes to
	// the heap, and a loss burst sends NACKs by the hundred thousand, each one
	// zeroing a fresh buffer. Profiled on a lab edge under overload, that was a
	// third of the NACK path's CPU and gigabytes a second of memory traffic
	// taken from the receive workers. Nothing keeps the buffer past this call:
	// a retransmit is copied before it is re-injected and a response is decoded
	// into a struct of its own.
	rp := respBufs.Get().(*[respBufSize]byte)
	defer respBufs.Put(rp)
	rbuf := rp[:]
	unicastACK := false
	// The callback of the worker that owns this gap's flow. Resolved once: a
	// recovered frame belongs in that worker's pipeline and nowhere else.
	reinject := t.recoverFor(e)
	for {
		_ = conn.SetReadDeadline(deadline)
		nr, _, err := conn.ReadFrom(rbuf)
		if err != nil { // timeout / closed
			break
		}

		// A data frame (the unicast retransmit) confirms recovery: re-inject it
		// through the listener pipeline (Observe auto-fills the gap and fans it
		// out downstream), cancel, and return: regardless of whether the ACK
		// arrived first or not.
		if reinject != nil && nr >= minRetransmitFrame && binary.BigEndian.Uint32(rbuf[0:4]) == nackMagic {
			cp := make([]byte, nr)
			copy(cp, rbuf[:nr])
			if !reinject(cp) {
				// The pipeline REJECTED the frame, a BRC-131 announce that
				// fails the block-control gate is the case. Asking again cannot
				// help: the retry endpoint holds exactly this frame and the gate
				// will reject it every time. Stop retrying, but do NOT book a
				// repair: the gap is real and permanent, so it must read as
				// unrecovered or the repair ratio reports success for data no
				// consumer ever received.
				t.abandonGap(e, "rejected")
				t.log.Debug("NACK: unicast retransmit rejected by the pipeline",
					"endpoint", endpoint.Addr, "seq_num", e.seqNum, "bytes", nr)
				return
			}
			if t.retiredReturn(e) {
				// The cache returned the frame the numbering a restart retired
				// had at this SeqNum, not this numbering's: delivered, but not
				// this gap's repair. Ask the next cache, as on a MISS.
				t.log.Debug("NACK: unicast retransmit is the retired numbering's frame, advancing endpoint",
					"endpoint", endpoint.Addr, "seq_num", e.seqNum)
				t.advanceEndpoint(e, true, len(snap))
				return
			}
			t.cancelGap(e)
			t.log.Debug("NACK: unicast retransmit recovered", "endpoint", endpoint.Addr, "seq_num", e.seqNum, "bytes", nr)
			return
		}

		if resp, derr := DecodeResponse(rbuf[:nr]); derr == nil {
			switch resp.MsgType {
			case MsgTypeACK:
				// Whatever its flags, an ACK says a cache holds the frame, so
				// a tail probe it answers found a real loss (unless the frame
				// may be the retired numbering's: see confirmProbe).
				if e.speculative && t.confirmProbe(e) {
					e.speculative = false
				}
				// An ACK says a retransmit was dispatched, not that it arrived
				// (BRC-126 §ACK Response, "Repair confirmation"), so it never
				// closes the gap by itself: only the frame does.
				if resp.Flags&respFlagUnicastSent != 0 && reinject != nil {
					// The copy comes back on this socket: keep draining for
					// it, and on timeout escalate to another cache.
					unicastACK = true
					deadline = time.Now().Add(unicastDrainWindow)
					continue
				}
				if resp.Flags&respFlagUnicastSent != 0 && resp.Flags&respFlagMulticastSent == 0 {
					// The repair was sent ONLY as a unicast return this
					// listener has no way to consume, no re-injection
					// callback, so the data frame drained above was
					// discarded. Cancelling here would book a suppression
					// for a frame that reached no consumer, which is how a
					// dead recovery path reads as a healthy one. Book it
					// unrecovered instead: the hole is real.
					t.abandonGap(e, "no_recover")
					t.log.Warn("NACK: unicast-only repair with no re-injection callback; gap unrecoverable",
						"endpoint", endpoint.Addr, "seq_num", e.seqNum, "worker", e.owner)
					return
				}
				// A bare or multicast-flagged ACK, or a unicast copy this
				// listener cannot take beside a multicast one: the copy
				// travels on the data plane. BRC-126 lets a listener cancel on
				// such an ACK, accepting that a lost copy is never asked for
				// again; this one does not, because the copy can be lost on
				// the same impaired path as the original, and a gap closed on
				// the ACK then books a repair for a frame no consumer got. The
				// gap stays pending for Observe's auto-fill (or Fill) when the
				// copy arrives, and until then the attempt counts as a round,
				// exactly like a timeout: a lost copy is asked for again, and
				// once the budget is spent the gap is booked unrecovered.
				t.advanceEndpoint(e, false, 0)
				t.log.Debug("NACK: ACK received, awaiting the data-plane copy", "endpoint", endpoint.Addr, "seq_num", e.seqNum, "flags", resp.Flags)
				return
			case MsgTypeMISS:
				// A probe MISS is a definitive answer: that SeqNum does not
				// exist. Escalating tiers would only ask other caches about a
				// frame that was never sent, so retire the probe here, unless
				// a later frame proved the loss while the exchange ran (the
				// stored entry is authoritative, not this copy).
				if e.speculative && t.probeMissed(e) {
					t.log.Debug("tail probe: MISS (flow idle, no loss)", "endpoint", endpoint.Addr, "seq_num", e.seqNum)
					return
				}
				t.log.Debug("NACK: MISS received, advancing endpoint", "endpoint", endpoint.Addr, "seq_num", e.seqNum)
				t.advanceEndpoint(e, true, len(snap))
				return
			case frame.MsgTypeTHROTTLED:
				t.log.Debug("NACK: THROTTLED received, holding gap", "endpoint", endpoint.Addr, "seq_num", e.seqNum, "bucket", resp.Flags&0x0F)
				t.throttleGap(e, resp.Flags)
				return
			}
			return
		}
		// Unknown datagram; keep draining until the deadline.
	}

	// Drain ended without the data frame (a recovered data frame returns inline).
	if unicastACK {
		// The cache claimed it has the frame but the unicast retransmit never
		// arrived (lost in transit). Escalate to another cache rather than
		// dropping the gap, a frame lost on this path may be repairable from a
		// node that received it over a clean path.
		t.advanceEndpoint(e, true, len(snap))
		return
	}
	t.advanceEndpoint(e, false, 0)
}

// respFlagMulticastSent and respFlagUnicastSent mirror the retry-endpoint ACK
// flag bits indicating which retransmit paths actually dispatched (BRC-126).
// Each is set independently, so an ACK naming ONLY the unicast path is the case
// where a listener that cannot re-inject has genuinely lost the frame.
const (
	respFlagMulticastSent byte = 0x01
	respFlagUnicastSent   byte = 0x02
)

// minRetransmitFrame is the smallest datagram treated as a unicast data
// retransmit rather than a (16-byte) control response. A BRC frame header is
// larger; this stays well above ResponseSize.
const minRetransmitFrame = 64

// unicastDrainWindow bounds the extra wait for the second datagram (data after
// ACK, or ACK after data) once the first has been seen.
const unicastDrainWindow = 80 * time.Millisecond

// throttleHintBase is the protocol unit for the THROTTLED backoff hint: the
// suggested hold is throttleHintBase << bucket, where bucket is the low nibble
// of the response Flags byte (BRC-126).
const throttleHintBase = 125 * time.Millisecond

// throttleGap parks a gap after a THROTTLED congestion signal. Unlike a failed
// round it neither advances the endpoint nor consumes the retry budget, the
// endpoint is healthy and a multicast repair is likely propagating, so the gap
// holds for the hinted backoff (jittered) and retries the same endpoint. GapTTL
// remains the absolute safety net; Fill cancels the gap if the repair arrives.
func (t *Tracker) throttleGap(e *gapEntry, flags byte) {
	hold := throttleHintBase << uint(flags&0x0F)
	if hold > t.cfg.BackoffMax || hold <= 0 { // <=0 guards shift overflow
		hold = t.cfg.BackoffMax
	}
	half := hold / 2
	wait := half + time.Duration(rand.Int64N(int64(half)+1))

	t.mu.Lock()
	defer t.mu.Unlock()
	fs, ok := t.flows[e.hashKey]
	if !ok {
		return
	}
	entry, ok := exchangeEntry(fs, e)
	if !ok {
		return
	}
	entry.retries++
	entry.nextAttempt = time.Now().Add(wait)
	if t.rec != nil {
		t.rec.NACKThrottled(flowLabel(e.groupIdx), srcStr(e.source))
	}
}

// advanceEndpoint updates retry state after a NACK attempt. It distinguishes
// tier escalation (free, instant progress toward the warm cache) from a failed
// recovery round (which backs off and consumes the retry budget):
//
//   - immediate=true (MISS) with tiers still to try: escalate to the next
//     endpoint and retry immediately. This is discovery, not failure, so the
//     fail-round counter resets and no backoff applies.
//   - otherwise (MISS at the deepest tier, or any timeout/error): count a
//     failed round and back off exponentially from BackoffBase, doubling per
//     round and capped at BackoffMax, with full jitter to de-synchronise
//     listeners. endpointIdx still advances so a timeout fails over toward the
//     deepest tier; the clamp in sendNACK keeps further attempts pinned there.
//
// numEndpoints is the live endpoint count (0 from error paths, which cannot
// know it and are always treated as a failed round).
func (t *Tracker) advanceEndpoint(e *gapEntry, immediate bool, numEndpoints int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	fs, ok := t.flows[e.hashKey]
	if !ok {
		return
	}
	entry, ok := exchangeEntry(fs, e)
	if !ok {
		return
	}

	entry.retries++
	entry.endpointIdx++

	exhausted := numEndpoints > 0 && entry.endpointIdx >= numEndpoints
	if immediate && !exhausted {
		// Clean tier escalation: instant retry at the next tier.
		entry.failRounds = 0
		entry.nextAttempt = time.Now()
		return
	}

	// Failed recovery round: exponential backoff seeded by consecutive failures,
	// not total attempts, so escalation depth never inflates the delay.
	entry.failRounds++
	backoff := t.cfg.BackoffBase << uint(entry.failRounds-1)
	if backoff > t.cfg.BackoffMax || backoff <= 0 { // <=0 guards shift overflow
		backoff = t.cfg.BackoffMax
	}
	// Full jitter over [backoff/2, backoff].
	half := backoff / 2
	entry.nextAttempt = time.Now().Add(half + time.Duration(rand.Int64N(int64(half)+1)))
}

// PendingGaps returns the total number of unresolved gap entries across all flows.
func (t *Tracker) PendingGaps() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.pendingTotal
}

// Pending reports whether any of seqs is still a pending gap on the flow
// hashKey: detected or requested, and neither recovered nor given up. The
// reassembly buffer asks this to keep an object's slot open while its missing
// fragments are still being repaired.
func (t *Tracker) Pending(hashKey uint64, seqs []uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	fs, ok := t.flows[hashKey]
	if !ok {
		return false
	}
	for _, seq := range seqs {
		if _, ok := fs.pending[seq]; ok {
			return true
		}
	}
	return false
}

// ActiveFlows returns the number of active flows being tracked.
func (t *Tracker) ActiveFlows() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.flows)
}

// abandonedTTL bounds how long an abandoned seqNum is remembered for late-fill
// accounting; abandonedMax bounds the memory per flow under a NACK storm.
const (
	abandonedTTL = 2 * time.Minute
	abandonedMax = 4096
)

// bookAbandon records that a real (non-speculative) gap was given up on: the
// unrecovered counter (unchanged), the reason, and the seqNum for late-fill
// detection. Caller holds t.mu.
func (t *Tracker) bookAbandon(fs *flowState, seq uint64, src net.IP, reason string) {
	if fs.abandoned == nil {
		fs.abandoned = make(map[uint64]time.Time)
	}
	if len(fs.abandoned) < abandonedMax {
		fs.abandoned[seq] = time.Now()
	}
	if t.rec != nil {
		t.rec.GapUnrecovered(fs.flowType, srcStr(src))
		t.rec.GapAbandoned(fs.flowType, srcStr(src), reason)
	}
}

// noteLateFill books a frame that arrived for an already-abandoned gap and
// forgets the seqNum. Caller holds t.mu. Reports whether it was one.
func (t *Tracker) noteLateFill(fs *flowState, seq uint64) bool {
	if fs.abandoned == nil {
		return false
	}
	if _, ok := fs.abandoned[seq]; !ok {
		return false
	}
	delete(fs.abandoned, seq)
	if t.rec != nil {
		t.rec.GapLateFilled(fs.flowType, srcStr(fs.source))
	}
	return true
}

// abandonGap removes a gap that can never be filled, WITHOUT booking a fill.
// cancelGap is the success path (it calls bookFill and counts a suppression);
// this is the failure path, so the gap is counted unrecovered instead.
func (t *Tracker) abandonGap(e *gapEntry, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	fs, ok := t.flows[e.hashKey]
	if !ok {
		return
	}
	// The stored entry is authoritative, not the exchange's copy: a later
	// frame can prove a probe lost while its exchange runs, and a gap filled
	// meanwhile is not abandoned at all.
	pend, ok := exchangeEntry(fs, e)
	if !ok {
		return
	}
	t.delPending(fs, e.seqNum)
	// A speculative tail probe that comes back rejected was never an
	// observed loss, so it is retired without booking: booking it would
	// manufacture phantom loss on an idle flow. It still counts against the
	// consecutive-miss budget. A probe at a SeqNum the retired numbering held
	// ends here on every attempt when confirmProbe refuses its ACK and there
	// is no re-injection path, and would otherwise be issued again on every
	// sweep until the flow expires.
	if pend.speculative {
		t.retireProbe(fs, e.seqNum)
		return
	}
	t.clearProbing(fs, e.seqNum)
	t.bookAbandon(fs, e.seqNum, pend.source, reason)
}

// retiredReturn reports, and clears, the mark ObserveFrom left on e's pending
// entry when the frame re-injected for it was the retired numbering's.
func (t *Tracker) retiredReturn(e *gapEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if fs, ok := t.flows[e.hashKey]; ok {
		if pend, found := exchangeEntry(fs, e); found && pend.retiredReturn {
			pend.retiredReturn = false
			return true
		}
	}
	return false
}

// cancelGap closes a gap whose frame came back on the NACK socket and was
// re-injected: the one confirmation a NACK exchange itself can give.
func (t *Tracker) cancelGap(e *gapEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if fs, ok := t.flows[e.hashKey]; ok {
		if pend, found := exchangeEntry(fs, e); found {
			t.delPending(fs, e.seqNum)
			// e is a shallow copy taken at dispatch; the stored entry is
			// authoritative for the speculative flag.
			t.bookFill(fs, pend)
		}
	}
}
