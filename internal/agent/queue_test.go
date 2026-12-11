package agent

import (
	"testing"

	"github.com/thumbops/agent/internal/protocol"
)

func TestTargetKey(t *testing.T) {
	for _, c := range []struct {
		act  protocol.Action
		want string
	}{
		{protocol.Action{Type: protocol.ActionDrain, Params: protocol.Params{Node: "n1"}}, "node/n1"},
		{protocol.Action{Type: protocol.ActionCordon, Params: protocol.Params{Node: "n1"}}, "node/n1"},
		{protocol.Action{Type: protocol.ActionScale, Params: protocol.Params{Namespace: "ns", Deployment: "d"}}, "deployment/ns/d"},
		{protocol.Action{Type: protocol.ActionRolloutRestart, Params: protocol.Params{Namespace: "ns", Deployment: "d"}}, "deployment/ns/d"},
		{protocol.Action{Type: protocol.ActionScale, Params: protocol.Params{Namespace: "ns", Kind: protocol.KindDeployment, Name: "d"}}, "deployment/ns/d"},
		{protocol.Action{Type: protocol.ActionRolloutRestart, Params: protocol.Params{Namespace: "ns", Kind: protocol.KindStatefulSet, Name: "d"}}, "statefulset/ns/d"},
		{protocol.Action{Type: protocol.ActionScale, Params: protocol.Params{Namespace: "ns", Kind: protocol.KindStatefulSet, Name: "d"}}, "statefulset/ns/d"},
		{protocol.Action{Type: protocol.ActionRolloutRestart, Params: protocol.Params{Namespace: "ns", Kind: protocol.KindDaemonSet, Name: "d"}}, "daemonset/ns/d"},
		{protocol.Action{ActionID: "y", Type: protocol.ActionScale, Params: protocol.Params{Namespace: "ns", Kind: protocol.KindDaemonSet, Name: "d"}}, "action/y"},
		{protocol.Action{ActionID: "z", Type: protocol.ActionRolloutRestart, Params: protocol.Params{Namespace: "ns", Kind: "CronJob", Name: "d"}}, "action/z"},
		{protocol.Action{ActionID: "x", Type: "unknown"}, "action/x"},
	} {
		if got := targetKey(c.act); got != c.want {
			t.Errorf("%s: got %q, want %q", c.act.Type, got, c.want)
		}
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestTargetQueuesRunInArrivalOrder(t *testing.T) {
	q := newTargetQueues()
	r1, l1 := q.enter("deployment/ns/d")
	r2, l2 := q.enter("deployment/ns/d")
	r3, l3 := q.enter("deployment/ns/d")
	other, lo := q.enter("deployment/ns/other")
	if !isClosed(r1) || isClosed(r2) || isClosed(r3) {
		t.Fatal("only the first turn on a target may start")
	}
	if !isClosed(other) {
		t.Fatal("another target must not wait")
	}
	l1()
	l1() // leaving twice is harmless
	if !isClosed(r2) || isClosed(r3) {
		t.Fatal("the second turn starts when the first leaves")
	}
	l2()
	if !isClosed(r3) {
		t.Fatal("the third turn starts when the second leaves")
	}
	l3()
	lo()
	if len(q.queues) != 0 {
		t.Fatalf("empty queues must be removed: %v", q.queues)
	}
}

func TestTargetQueuesWaiterLeavesBeforeItsTurn(t *testing.T) {
	q := newTargetQueues()
	r1, l1 := q.enter("node/n1")
	_, l2 := q.enter("node/n1") // stopped while waiting
	r3, l3 := q.enter("node/n1")
	l2()
	if !isClosed(r1) || isClosed(r3) {
		t.Fatal("a waiter leaving must not start the others")
	}
	l1()
	if !isClosed(r3) {
		t.Fatal("the next waiter starts when the running turn leaves")
	}
	l3()
}
