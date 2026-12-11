// Package agent ties together backend, local policy and executor: it sends
// heartbeats, receives actions through long polling, claims them, runs them
// and reports the result.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/thumbops/agent/internal/actions"
	"github.com/thumbops/agent/internal/backend"
	"github.com/thumbops/agent/internal/health"
	"github.com/thumbops/agent/internal/metrics"
	"github.com/thumbops/agent/internal/policy"
	"github.com/thumbops/agent/internal/protocol"

	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
)

type Config struct {
	Version           string
	HeartbeatInterval time.Duration // default 60s
	InitialBackoff    time.Duration // default 1s
	MaxBackoff        time.Duration // default 60s
	Logger            *slog.Logger
	Now               func() time.Time
	// Renew is called after every successful heartbeat (certificate renewal).
	Renew func(ctx context.Context) error
	// Status, if set, is sent with PUT /v1/agent/status every StatusInterval
	// and right away when a poll response has status_requested.
	Status         StatusSource
	StatusInterval time.Duration // default 60s
	StatusRetry    time.Duration // until the first summary is ready; default 5s
	// Nodes, if set, gives the heartbeat its node counts from a cache; while
	// it is not ready the heartbeat lists the nodes.
	Nodes NodeSource
	// Metrics and Health are optional (nil records nothing).
	Metrics *metrics.Metrics
	Health  *health.State
	// Progress throttling (defaults 5s and 30s).
	ProgressMinGap time.Duration
	ProgressMaxGap time.Duration
	// MaxConcurrentActions limits the actions running at the same time
	// (default 4). Actions on the same target always run one at a time.
	MaxConcurrentActions int
}

// StatusSource builds the cluster status summary; ok is false while it is
// not ready yet (informer caches not synced, e.g. missing RBAC).
type StatusSource interface {
	Collect(at time.Time) (s protocol.ClusterStatus, ok bool)
}

// NodeSource counts the cluster's nodes from a cache. It never blocks: ok is
// false while the cache is not synced (status off or missing RBAC).
type NodeSource interface {
	NodeCounts() (total, ready int, ok bool)
}

type Agent struct {
	cfg     Config
	backend *backend.Client
	kube    kubernetes.Interface
	exec    *actions.Executor
	policy  *policy.Policy
	log     *slog.Logger

	mu            sync.Mutex
	clockOffset   time.Duration
	poll          protocol.PollConfig
	lastActionID  string
	heartbeatOnly bool
	cancelRun     context.CancelFunc // stops Run; nil outside Run

	statusNow chan struct{} // status_requested from the backend
	fatal     chan error    // the error Run returns after stop

	targets *targetQueues  // one action at a time per target
	slots   chan struct{}  // MaxConcurrentActions tokens
	running sync.WaitGroup // action goroutines, waited for by Run
}

// ErrUnauthorized means the backend no longer accepts the certificate
// (cluster revoked or certificate expired): a new registration is needed.
var ErrUnauthorized = errors.New("the backend rejects the agent certificate: cluster revoked or certificate invalid, a new registration is needed (put a new bootstrap token in the bootstrap Secret and restart the agent)")

// unauthorized keeps the cause (401 or TLS alert) next to ErrUnauthorized.
func unauthorized(cause error) error {
	return fmt.Errorf("%w (%v)", ErrUnauthorized, cause)
}

func New(cfg Config, b *backend.Client, k kubernetes.Interface, exec *actions.Executor, pol *policy.Policy) *Agent {
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 60 * time.Second
	}
	if cfg.InitialBackoff == 0 {
		cfg.InitialBackoff = time.Second
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 60 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.StatusInterval == 0 {
		cfg.StatusInterval = 60 * time.Second
	}
	if cfg.StatusRetry == 0 {
		cfg.StatusRetry = 5 * time.Second
	}
	if cfg.ProgressMinGap == 0 {
		cfg.ProgressMinGap = 5 * time.Second
	}
	if cfg.ProgressMaxGap == 0 {
		cfg.ProgressMaxGap = 30 * time.Second
	}
	if cfg.MaxConcurrentActions <= 0 {
		cfg.MaxConcurrentActions = 4
	}
	return &Agent{
		cfg: cfg, backend: b, kube: k, exec: exec, policy: pol, log: cfg.Logger,
		poll:      protocol.PollConfig{WaitSeconds: 20},
		statusNow: make(chan struct{}, 1),
		fatal:     make(chan error, 1),
		targets:   newTargetQueues(),
		slots:     newSlots(cfg.MaxConcurrentActions),
	}
}

// stop makes Run return err: the first error wins.
func (a *Agent) stop(err error) {
	select {
	case a.fatal <- err:
	default: // another goroutine already reported a fatal error
	}
	a.mu.Lock()
	cancel := a.cancelRun
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// stopped is what Run returns once its context is done: the fatal error, if
// any, or nil for a shutdown.
func (a *Agent) stopped() error {
	select {
	case err := <-a.fatal:
		return err
	default:
		return nil
	}
}

// Run blocks until the context is canceled. It returns an error only if
// the agent can no longer work (ErrUnauthorized). Before returning it waits
// for the running actions to reach their stop points (an interrupted drain
// keeps its annotation and is resumed at the next start).
func (a *Agent) Run(ctx context.Context) error {
	defer a.running.Wait() // runs after cancel
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // also stops the heartbeat goroutine and the actions
	a.mu.Lock()
	a.cancelRun = cancel
	a.mu.Unlock()
	a.cfg.Health.MarkReady() // startup is complete: policy and identity are loaded

	if err := a.heartbeat(ctx); err != nil {
		if backend.Unauthorized(err) {
			return unauthorized(err)
		}
		a.log.Warn("first heartbeat failed", "err", err)
	}

	if a.cfg.Status != nil {
		go a.statusLoop(ctx, a.stop)
	}
	go func() {
		t := time.NewTicker(a.cfg.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := a.heartbeat(ctx); err != nil {
					if backend.Unauthorized(err) {
						a.stop(unauthorized(err))
						return
					}
					if ctx.Err() == nil {
						a.log.Warn("heartbeat failed", "err", err)
					}
				}
			}
		}
	}()

	a.resumeDrains(ctx)

	backoff := a.cfg.InitialBackoff
	for {
		if ctx.Err() != nil {
			return a.stopped()
		}

		if a.isHeartbeatOnly() {
			sleep(ctx, a.cfg.HeartbeatInterval)
			continue
		}

		pc := a.pollConfig()
		resp, err := a.backend.PollActions(ctx, pc.WaitSeconds)
		if err != nil {
			if ctx.Err() != nil {
				return a.stopped()
			}
			if backend.Unauthorized(err) {
				return unauthorized(err)
			}
			switch backend.Code(err) {
			case http.StatusUpgradeRequired:
				a.log.Error("agent version no longer supported: only the heartbeat stays active, upgrade the agent")
				a.setHeartbeatOnly()
				continue
			}
			a.log.Warn("polling for actions failed", "err", err, "retry_in", backoff)
			sleep(ctx, jitter(backoff))
			backoff = min(backoff*2, a.cfg.MaxBackoff)
			continue
		}
		backoff = a.cfg.InitialBackoff

		if resp.StatusRequested {
			select {
			case a.statusNow <- struct{}{}:
			default: // a refresh is already pending
			}
		}
		for _, act := range resp.Actions {
			a.dispatch(ctx, act)
		}
		if len(resp.Actions) == 0 && pc.IntervalSeconds > 0 {
			sleep(ctx, time.Duration(pc.IntervalSeconds)*time.Second)
		}
	}
}

// statusLoop sends the cluster status every StatusInterval and when the
// backend asks for it. A failed send is not retried: the next one carries
// fresher data anyway.
func (a *Agent) statusLoop(ctx context.Context, stop func(error)) {
	start := a.cfg.Now()
	warned := false
	wait := a.cfg.StatusRetry // the first summary as soon as it is ready
	for {
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		case <-a.statusNow:
			t.Stop()
		}
		s, ok := a.cfg.Status.Collect(a.serverNow())
		a.cfg.Metrics.StatusReady(ok)
		if !ok {
			if !warned && a.cfg.Now().Sub(start) > time.Minute {
				a.log.Warn("cluster status not available yet: check the thumbops-agent-status ClusterRole (get, list, watch on nodes, pods, deployments)")
				warned = true
			}
			wait = a.cfg.StatusRetry
			continue
		}
		wait = a.cfg.StatusInterval
		if err := a.backend.PutStatus(ctx, s); err != nil {
			if backend.Unauthorized(err) {
				stop(unauthorized(err))
				return
			}
			if ctx.Err() == nil {
				a.log.Warn("sending the cluster status failed", "err", err)
			}
			continue
		}
		a.cfg.Metrics.StatusSent(a.cfg.Now())
	}
}

// dispatch claims an action and runs it in its own goroutine, so that a long
// drain does not hold back the other actions. The claim stays here, in the
// poll loop: an action not yet claimed would be offered again by the next
// poll.
func (a *Agent) dispatch(ctx context.Context, act protocol.Action) {
	log := a.log.With("action_id", act.ActionID, "type", act.Type)
	if a.claim(ctx, act, log) {
		a.start(ctx, act, log, false)
	}
}

// start queues the action on its target and runs it in a goroutine that Run
// waits for. The turn is taken here, in arrival order.
func (a *Agent) start(ctx context.Context, act protocol.Action, log *slog.Logger, resumed bool) {
	ready, leave := a.targets.enter(targetKey(act))
	a.running.Add(1)
	go func() {
		defer a.running.Done()
		defer leave()
		a.run(ctx, act, log, ready, resumed)
	}()
}

// claim returns true when the backend gave the action to this agent: only
// then may it run. Expired actions are not even claimed.
func (a *Agent) claim(ctx context.Context, act protocol.Action, log *slog.Logger) bool {
	if !act.ExpiresAt.IsZero() && a.serverNow().After(act.ExpiresAt) {
		log.Warn("action expired, discarded without running it", "expires_at", act.ExpiresAt)
		a.cfg.Metrics.ActionOutcome(act.Type, metrics.OutcomeExpired)
		return false
	}
	err := a.backend.Claim(ctx, act.ActionID)
	if err == nil {
		return true
	}
	switch code := backend.Code(err); {
	case backend.Unauthorized(err):
		log.Error("claim refused: the backend rejects the agent certificate", "err", err)
		a.stop(unauthorized(err))
	case code == http.StatusConflict:
		log.Info("action already claimed, discarded")
		a.cfg.Metrics.ActionOutcome(act.Type, metrics.OutcomeDiscarded)
	case code == http.StatusGone:
		log.Info("action expired or canceled, discarded")
		a.cfg.Metrics.ActionOutcome(act.Type, metrics.OutcomeDiscarded)
	default:
		log.Error("claim failed: the action will be offered again", "err", err)
	}
	return false
}

// run runs a claimed action (or a resumed drain) once its turn on the target
// has come (ready) and an execution slot is free, then sends the result.
// While it waits it sends progress, which renews the claim lease and lets
// the backend stop it with 409/410.
func (a *Agent) run(ctx context.Context, act protocol.Action, log *slog.Logger, ready <-chan struct{}, resumed bool) {
	actx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	rep := newProgressReporter(actx, a.backend, act.ActionID, cancel, a.serverNow, log, a.cfg.ProgressMinGap, a.cfg.ProgressMaxGap)
	rep.requireFirstAck = resumed

	if !a.wait(actx, ready, rep, log, "waiting for another action on the same target to finish") {
		a.interrupted(ctx, actx, act, log)
		return
	}
	if !a.wait(actx, a.slots, rep, log, "waiting for a free slot: the agent is running the maximum number of actions") {
		a.interrupted(ctx, actx, act, log)
		return
	}
	defer func() { a.slots <- struct{}{} }()

	var res protocol.Result
	if err := a.checkPolicy(actx, act); isViolation(err) {
		if resumed {
			log.Warn("interrupted drain rejected by the local policy", "node", act.Params.Node, "reason", err)
			if aerr := a.exec.AbandonDrain(actx, act.Params.Node); aerr != nil {
				log.Error("cannot remove the drain-in-progress annotation", "node", act.Params.Node, "err", aerr)
			}
		} else {
			log.Warn("action rejected by the local policy", "reason", err)
		}
		res = a.rejected(act, err)
	} else if err != nil {
		// Not a rejection: a resumed drain keeps its annotation and the
		// node is left as it is.
		log.Error("action not run: the local policy could not be checked", "err", err)
		res = a.unchecked(act, err)
	} else {
		if resumed {
			log.Info("resuming an interrupted drain", "node", act.Params.Node)
		}
		var send bool
		if res, send = a.execute(ctx, actx, act, log, rep); !send {
			return
		}
	}

	a.sendResult(ctx, act.ActionID, res, log)
	a.mu.Lock()
	a.lastActionID = act.ActionID
	a.mu.Unlock()
}

// wait takes from ch (a turn that has come, or a free slot). While it waits
// it reports progress at least every ProgressMaxGap, so that the claim lease
// does not expire. It returns false if the action is stopped first.
func (a *Agent) wait(actx context.Context, ch <-chan struct{}, rep *progressReporter, log *slog.Logger, msg string) bool {
	select {
	case <-ch:
		return true
	default:
	}
	log.Info("action queued: " + msg)
	t := time.NewTicker(a.cfg.ProgressMaxGap)
	defer t.Stop()
	for {
		rep.report(protocol.Progress{UpdatedAt: a.serverNow(), Message: msg})
		select {
		case <-ch:
			return true
		case <-actx.Done():
			return false
		case <-t.C:
		}
	}
}

// rejected builds the result of an action the local policy rejects and
// records its outcome.
func (a *Agent) rejected(act protocol.Action, reason error) protocol.Result {
	now := a.cfg.Now().UTC()
	a.cfg.Metrics.ActionOutcome(act.Type, protocol.StatusRejected)
	return protocol.Result{Status: protocol.StatusRejected, StartedAt: now, FinishedAt: now, Message: reason.Error()}
}

// unchecked builds the result of an action that was not run because the
// local policy could not be checked (the node could not be read): the
// cluster is not changed.
func (a *Agent) unchecked(act protocol.Action, cause error) protocol.Result {
	now := a.cfg.Now().UTC()
	a.cfg.Metrics.ActionOutcome(act.Type, protocol.StatusFailed)
	return protocol.Result{Status: protocol.StatusFailed, StartedAt: now, FinishedAt: now, Message: cause.Error()}
}

func isViolation(err error) bool {
	var v *policy.Violation
	return errors.As(err, &v)
}

// execute runs an action with its progress reporter. send is false when no
// result must be sent: the action was interrupted (see interrupted).
func (a *Agent) execute(ctx, actx context.Context, act protocol.Action, log *slog.Logger, rep *progressReporter) (res protocol.Result, send bool) {
	log.Info("running action", "params", act.Params, "requested_by", act.RequestedBy)
	a.cfg.Metrics.ActionStarted()
	start := time.Now()
	res = a.exec.Execute(actx, act, rep.report)
	a.cfg.Metrics.ObserveActionDuration(act.Type, time.Since(start))
	a.cfg.Metrics.ActionFinished()
	if a.interrupted(ctx, actx, act, log) {
		return res, false
	}
	a.cfg.Metrics.ActionOutcome(act.Type, res.Status)
	log.Info("action finished", "status", res.Status, "message", res.Message)
	return res, true
}

// interrupted reports whether the action was stopped before it finished, in
// which case no result is sent: the backend stopped tracking it (409/410 on
// progress, or a resumed drain it did not confirm), the backend rejects the
// agent certificate (the whole agent stops), or the agent is shutting down.
func (a *Agent) interrupted(ctx, actx context.Context, act protocol.Action, log *slog.Logger) bool {
	cause := context.Cause(actx)
	switch {
	case errors.Is(cause, actions.ErrActionGone):
		a.cfg.Metrics.ActionOutcome(act.Type, metrics.OutcomeDiscarded)
		log.Warn("action stopped: the backend no longer tracks it, no result sent")
	case errors.Is(cause, errUnauthorized):
		log.Error("action interrupted: the backend rejects the agent certificate")
		a.stop(unauthorized(cause))
	case ctx.Err() != nil:
		log.Info("action interrupted by shutdown; an interrupted drain is resumed at the next start")
	default:
		return false
	}
	return true
}

// resumeDrains finishes the drains interrupted by a restart (nodes with the
// drain-in-progress annotation), without a new claim, each in its own
// goroutine: they do not delay the first poll. The current local policy is
// checked again, and the drain changes nothing until the backend accepts its
// first progress.
func (a *Agent) resumeDrains(ctx context.Context) {
	acts, dropped, err := a.exec.InProgressDrains(ctx)
	if err != nil {
		a.log.Warn("cannot look for interrupted drains", "err", err)
		return
	}
	for _, node := range dropped {
		a.log.Warn("unreadable drain-in-progress annotation removed; the node stays cordoned", "node", node)
	}
	for _, act := range acts {
		a.start(ctx, act, a.log.With("action_id", act.ActionID, "type", act.Type), true)
	}
}

// checkPolicy returns a *policy.Violation when the local policy rejects the
// action, and any other error when the policy could not be checked: the
// action must not run in either case.
func (a *Agent) checkPolicy(ctx context.Context, act protocol.Action) error {
	if err := a.policy.Check(act); err != nil {
		return err
	}
	if protocol.IsNodeAction(act.Type) {
		n, err := a.kube.CoreV1().Nodes().Get(ctx, act.Params.Node, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil // there is no node to protect: the executor reports it
		}
		if err != nil {
			// Fail closed: the executor reads the node again, and if that
			// read succeeded the control plane check would be skipped.
			return fmt.Errorf("cannot read node %s to check it against the local policy, the node was not changed: %w", act.Params.Node, err)
		}
		return a.policy.CheckNode(n.Name, n.Labels)
	}
	return nil
}

// sendResult retries until the backend confirms: the result must never be
// lost. It gives up only on 400/409/410, and on 401 or a rejected
// certificate, which stops the agent: nothing can be delivered until it
// registers again.
func (a *Agent) sendResult(ctx context.Context, id string, res protocol.Result, log *slog.Logger) {
	backoff := a.cfg.InitialBackoff
	for {
		err := a.backend.SendResult(ctx, id, res)
		if err == nil {
			return
		}
		if backend.Unauthorized(err) {
			log.Error("result not sent: the backend rejects the agent certificate", "status", res.Status, "err", err)
			a.stop(unauthorized(err))
			return
		}
		switch backend.Code(err) {
		case http.StatusBadRequest, http.StatusConflict, http.StatusGone:
			log.Error("the backend rejected the result", "err", err)
			return
		}
		if ctx.Err() != nil {
			log.Error("result not sent: agent shutting down", "status", res.Status)
			return
		}
		log.Warn("sending the result failed, retrying", "err", err, "retry_in", backoff)
		sleep(ctx, jitter(backoff))
		backoff = min(backoff*2, a.cfg.MaxBackoff)
	}
}

// permission is a verb on a resource, checked with a
// SelfSubjectAccessReview.
type permission struct{ verb, group, resource, subresource string }

// Permissions checked for each action type, reported in the heartbeat.
var actionPermissions = map[string][]permission{
	protocol.ActionRolloutRestart: workloadPermissions(protocol.KindDeployment),
	protocol.ActionScale:          workloadPermissions(protocol.KindDeployment),
	protocol.ActionCordon:         {{verb: "get", resource: "nodes"}, {verb: "patch", resource: "nodes"}},
	protocol.ActionUncordon:       {{verb: "get", resource: "nodes"}, {verb: "patch", resource: "nodes"}},
	protocol.ActionDrain: {
		{verb: "get", resource: "nodes"}, {verb: "patch", resource: "nodes"},
		{verb: "list", resource: "pods"}, {verb: "create", resource: "pods", subresource: "eviction"},
	},
}

// permissions checks the RBAC each action needs, with one
// SelfSubjectAccessReview per distinct permission. The first map is the
// heartbeat's permissions (Deployments for rollout-restart and scale); the
// second is its workload_permissions, per workload kind.
func (a *Agent) permissions(ctx context.Context) (map[string]bool, map[string]map[string]bool) {
	cache := map[permission]bool{}
	canAll := func(needed []permission) bool {
		for _, p := range needed {
			allowed, seen := cache[p]
			if !seen {
				allowed = a.canI(ctx, p)
				cache[p] = allowed
			}
			if !allowed {
				return false
			}
		}
		return true
	}
	perms := make(map[string]bool, len(protocol.ActionTypes))
	for _, t := range protocol.ActionTypes {
		perms[t] = canAll(actionPermissions[t])
	}
	workload := map[string]map[string]bool{}
	for _, t := range protocol.ActionTypes {
		for _, kind := range protocol.WorkloadKindsFor(t) {
			if workload[t] == nil {
				workload[t] = map[string]bool{}
			}
			workload[t][kind] = canAll(workloadPermissions(kind))
		}
	}
	return perms, workload
}

// canI reports whether the agent has a permission; an error counts as no.
func (a *Agent) canI(ctx context.Context, p permission) bool {
	review, err := a.kube.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authv1.SelfSubjectAccessReview{
		Spec: authv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authv1.ResourceAttributes{
			Verb: p.verb, Group: p.group, Resource: p.resource, Subresource: p.subresource,
		}},
	}, metav1.CreateOptions{})
	return err == nil && review.Status.Allowed
}

// workloadPermissions is what rollout-restart and scale need on a kind.
func workloadPermissions(kind string) []permission {
	res := map[string]string{
		protocol.KindDeployment: "deployments", protocol.KindStatefulSet: "statefulsets", protocol.KindDaemonSet: "daemonsets",
	}[kind]
	return []permission{{verb: "get", group: "apps", resource: res}, {verb: "patch", group: "apps", resource: res}}
}

// nodeCounts takes the node counts from the cache when it is synced, and
// lists the nodes otherwise: the heartbeat never waits for an informer.
func (a *Agent) nodeCounts(ctx context.Context) (total, ready int, err error) {
	if a.cfg.Nodes != nil {
		if total, ready, ok := a.cfg.Nodes.NodeCounts(); ok {
			return total, ready, nil
		}
	}
	nodes, err := a.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, 0, err
	}
	for i := range nodes.Items {
		if nodeReady(&nodes.Items[i]) {
			ready++
		}
	}
	return len(nodes.Items), ready, nil
}

// nodeReady reports whether the node has the condition Ready=True.
func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (a *Agent) heartbeat(ctx context.Context) error {
	defer a.cfg.Health.HeartbeatAttempted() // any outcome proves the loop is alive
	req := protocol.HeartbeatRequest{AgentVersion: a.cfg.Version}
	req.Permissions, req.WorkloadPermissions = a.permissions(ctx)
	if v, err := discovery.ToServerVersionInterfaceWithContext(a.kube.Discovery()).ServerVersionWithContext(ctx); err == nil {
		req.KubernetesVersion = v.GitVersion
	} else {
		a.log.Warn("cannot read the Kubernetes version", "err", err)
	}
	if total, ready, err := a.nodeCounts(ctx); err == nil {
		req.Nodes.Total, req.Nodes.Ready = total, ready
	} else {
		a.log.Warn("cannot list the nodes", "err", err)
	}
	a.mu.Lock()
	req.LastActionID = a.lastActionID
	a.mu.Unlock()

	sent := a.cfg.Now()
	resp, err := a.backend.Heartbeat(ctx, req)
	if err != nil {
		return err
	}
	a.cfg.Metrics.HeartbeatSucceeded(a.cfg.Now())
	a.mu.Lock()
	if !resp.ServerTime.IsZero() {
		a.clockOffset = resp.ServerTime.Sub(sent)
	}
	if resp.Poll.WaitSeconds > 0 || resp.Poll.IntervalSeconds > 0 {
		a.poll = resp.Poll
	}
	a.mu.Unlock()

	if a.cfg.Renew != nil {
		if err := a.cfg.Renew(ctx); err != nil {
			a.log.Error("certificate renewal failed", "err", err)
		}
	}
	return nil
}

func (a *Agent) serverNow() time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cfg.Now().Add(a.clockOffset)
}

func (a *Agent) pollConfig() protocol.PollConfig {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.poll
}

func (a *Agent) isHeartbeatOnly() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.heartbeatOnly
}

func (a *Agent) setHeartbeatOnly() {
	a.mu.Lock()
	a.heartbeatOnly = true
	a.mu.Unlock()
	a.cfg.Metrics.SetHeartbeatOnly()
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return d/2 + rand.N(d/2+1)
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// String makes the state readable in debug logs.
func (a *Agent) String() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return fmt.Sprintf("agent(last=%s offset=%s poll=%+v)", a.lastActionID, a.clockOffset, a.poll)
}
