package agent

import (
	"strings"
	"sync"

	"github.com/thumbops/agent/internal/protocol"
)

// targetKey names the object an action changes. Actions with the same key
// never overlap: the idempotency annotations hold only the last action, and
// two read-then-patch sequences on one object could interleave.
func targetKey(act protocol.Action) string {
	switch {
	case protocol.IsNodeAction(act.Type):
		return "node/" + act.Params.Node
	case protocol.IsWorkloadAction(act.Type):
		w, err := protocol.ResolveWorkload(act)
		if err != nil {
			return "action/" + act.ActionID // rejected without touching the cluster
		}
		// A Deployment and a StatefulSet may share a name: different objects.
		return strings.ToLower(w.Kind) + "/" + w.Namespace + "/" + w.Name
	}
	return "action/" + act.ActionID // unknown type: nothing to serialize against
}

// targetQueues serializes the actions on each target in arrival order.
type targetQueues struct {
	mu     sync.Mutex
	queues map[string][]chan struct{}
}

func newTargetQueues() *targetQueues {
	return &targetQueues{queues: map[string][]chan struct{}{}}
}

// enter queues a turn on key. ready is closed when every earlier turn on the
// same key has left; leave must be called exactly once, whether or not the
// turn came (it is safe to call it more than once).
func (q *targetQueues) enter(key string) (ready <-chan struct{}, leave func()) {
	ch := make(chan struct{})
	q.mu.Lock()
	q.queues[key] = append(q.queues[key], ch)
	if len(q.queues[key]) == 1 {
		close(ch)
	}
	q.mu.Unlock()
	var once sync.Once
	return ch, func() { once.Do(func() { q.leave(key, ch) }) }
}

func (q *targetQueues) leave(key string, ch chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.queues[key]
	for i, c := range queue {
		if c != ch {
			continue
		}
		queue = append(queue[:i], queue[i+1:]...)
		if i == 0 && len(queue) > 0 {
			close(queue[0]) // the next turn starts
		}
		break
	}
	if len(queue) == 0 {
		delete(q.queues, key)
	} else {
		q.queues[key] = queue
	}
}

// slots limits how many actions run at the same time: receive to take a
// slot, send to give it back.
func newSlots(n int) chan struct{} {
	ch := make(chan struct{}, n)
	for range n {
		ch <- struct{}{}
	}
	return ch
}
