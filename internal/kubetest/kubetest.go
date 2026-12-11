// Package kubetest wraps the client-go fake clientset for the agent's tests.
// Reactors add what the fake clientset does not do by itself: denied verbs
// (403, also reported by SelfSubjectAccessReviews), the Eviction API with
// PodDisruptionBudgets (429), transient errors on node reads (500), and a
// record of the successful patches and evictions.
package kubetest

import (
	"encoding/json"
	"fmt"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// ServerVersion is the version the fake API server reports.
const ServerVersion = "v1.34.3"

// KubeSystemUID is the UID of the kube-system namespace.
const KubeSystemUID = "b3b0c1c2-0000-4000-8000-000000000001"

type Cluster struct {
	*fake.Clientset

	mu          sync.Mutex
	denied      map[string]bool // e.g. "patch apps/deployments"
	evictBlocks map[string]int  // "ns/pod" → how many 429s to return; -1 = always
	nodeErrors  map[string]int  // node → how many 500s to return on get
	patches     []string
	evictions   []string
}

func New() *Cluster {
	cs := fake.NewClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: KubeSystemUID}})
	cs.Discovery().(*fakediscovery.FakeDiscovery).FakedServerVersion = &version.Info{GitVersion: ServerVersion}
	c := &Cluster{
		Clientset:   cs,
		denied:      map[string]bool{},
		evictBlocks: map[string]int{},
		nodeErrors:  map[string]int{},
	}
	tracker := k8stesting.ObjectReaction(cs.Tracker())
	cs.PrependReactor("*", "*", c.react(tracker))
	return c
}

func permKey(verb, group, resource, sub string) string {
	r := resource
	if sub != "" {
		r += "/" + sub
	}
	if group != "" {
		r = group + "/" + r
	}
	return verb + " " + r
}

// react runs before the fake clientset's own object tracker.
func (c *Cluster) react(tracker k8stesting.ReactionFunc) k8stesting.ReactionFunc {
	return func(action k8stesting.Action) (bool, runtime.Object, error) {
		res := action.GetResource()
		if res.Resource == "selfsubjectaccessreviews" {
			return c.accessReview(action)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		key := permKey(action.GetVerb(), res.Group, res.Resource, action.GetSubresource())
		if c.denied[key] {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: res.Group, Resource: res.Resource}, "", fmt.Errorf("%s is forbidden", key))
		}
		switch a := action.(type) {
		case k8stesting.GetActionImpl:
			if res.Resource == "nodes" && c.nodeErrors[a.Name] > 0 {
				c.nodeErrors[a.Name]--
				return true, nil, apierrors.NewInternalError(fmt.Errorf("transient error"))
			}
		case k8stesting.CreateActionImpl:
			if a.Subresource == "eviction" {
				return c.evict(a)
			}
		case k8stesting.PatchActionImpl:
			if a.PatchType != types.MergePatchType {
				return true, nil, apierrors.NewBadRequest("unexpected patch type " + string(a.PatchType))
			}
			handled, obj, err := tracker(action)
			if err == nil {
				c.patches = append(c.patches, kinds[res.Resource]+"/"+qualified(a.Namespace, a.Name))
			}
			return handled, obj, err
		}
		return false, nil, nil
	}
}

var kinds = map[string]string{"deployments": "deployment", "statefulsets": "statefulset", "daemonsets": "daemonset", "nodes": "node"}

func qualified(ns, name string) string {
	if ns == "" {
		return name
	}
	return ns + "/" + name
}

func (c *Cluster) accessReview(action k8stesting.Action) (bool, runtime.Object, error) {
	sar := action.(k8stesting.CreateAction).GetObject().(*authv1.SelfSubjectAccessReview).DeepCopy()
	a := sar.Spec.ResourceAttributes
	c.mu.Lock()
	sar.Status.Allowed = !c.denied[permKey(a.Verb, a.Group, a.Resource, a.Subresource)]
	c.mu.Unlock()
	return true, sar, nil
}

// evict must be called with the lock held.
func (c *Cluster) evict(a k8stesting.CreateActionImpl) (bool, runtime.Object, error) {
	ev := a.Object.(*policyv1.Eviction)
	key := a.Namespace + "/" + ev.Name
	podGVR := corev1.SchemeGroupVersion.WithResource("pods")
	if _, err := c.Tracker().Get(podGVR, a.Namespace, ev.Name); err != nil {
		return true, nil, err
	}
	if n := c.evictBlocks[key]; n != 0 {
		if n > 0 {
			c.evictBlocks[key] = n - 1
		}
		return true, nil, apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 0)
	}
	if err := c.Tracker().Delete(podGVR, a.Namespace, ev.Name); err != nil {
		return true, nil, err
	}
	c.evictions = append(c.evictions, key)
	return true, ev, nil
}

// --- state setup ---

func (c *Cluster) add(obj runtime.Object) {
	if err := c.Tracker().Add(obj); err != nil {
		panic(err)
	}
}

func (c *Cluster) AddDeployment(ns, name string, replicas int32) {
	c.add(&appsv1.Deployment{ObjectMeta: meta(ns, name),
		Spec: appsv1.DeploymentSpec{Replicas: &replicas, Template: corev1.PodTemplateSpec{}}})
}

// AddStatefulSet adds a StatefulSet; strategy is its updateStrategy type
// (RollingUpdate or OnDelete).
func (c *Cluster) AddStatefulSet(ns, name string, replicas int32, strategy string) {
	c.add(&appsv1.StatefulSet{ObjectMeta: meta(ns, name), Spec: appsv1.StatefulSetSpec{
		Replicas: &replicas, Template: corev1.PodTemplateSpec{},
		UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: appsv1.StatefulSetUpdateStrategyType(strategy)},
	}})
}

// AddDaemonSet adds a DaemonSet; strategy is its updateStrategy type
// (RollingUpdate or OnDelete).
func (c *Cluster) AddDaemonSet(ns, name, strategy string) {
	c.add(&appsv1.DaemonSet{ObjectMeta: meta(ns, name), Spec: appsv1.DaemonSetSpec{
		Template:       corev1.PodTemplateSpec{},
		UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.DaemonSetUpdateStrategyType(strategy)},
	}})
}

func meta(ns, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-" + name)}
}

func (c *Cluster) AddNode(name string, ready bool, labels map[string]string) {
	st := corev1.ConditionFalse
	if ready {
		st = corev1.ConditionTrue
	}
	m := meta("", name)
	m.Labels = labels
	c.add(&corev1.Node{ObjectMeta: m,
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: st}}}})
}

func (c *Cluster) AddPod(p corev1.Pod) {
	if p.UID == "" {
		p.UID = types.UID("uid-" + p.Name)
	}
	c.add(&p)
}

// Pod builds a running pod on a node, managed by the controller of the given
// kind and name (kind "" = no controller).
func Pod(ns, name, node, kind, owner string) corev1.Pod {
	p := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if kind != "" {
		yes := true
		p.OwnerReferences = []metav1.OwnerReference{{Kind: kind, Name: owner, Controller: &yes}}
	}
	return p
}

// Deny makes a call respond 403 and the matching access review answer
// "not allowed", e.g. Deny("patch", "apps", "deployments", "").
func (c *Cluster) Deny(verb, group, resource, sub string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.denied[permKey(verb, group, resource, sub)] = true
}

// BlockEviction simulates a PodDisruptionBudget: n responses 429, -1 forever.
func (c *Cluster) BlockEviction(ns, pod string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictBlocks[ns+"/"+pod] = n
}

// FailGetNode simulates a transient API error: the next n gets of the node
// respond 500.
func (c *Cluster) FailGetNode(name string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodeErrors[name] = n
}

// PatchNodeForTest applies a JSON merge patch to a node as a test setup
// step (not recorded in Patches).
func (c *Cluster) PatchNodeForTest(name string, patch map[string]any) {
	data, err := json.Marshal(patch)
	if err != nil {
		panic(err)
	}
	if _, _, err := k8stesting.ObjectReaction(c.Tracker())(k8stesting.NewRootPatchAction(
		corev1.SchemeGroupVersion.WithResource("nodes"), name, types.MergePatchType, data)); err != nil {
		panic(err)
	}
}

// --- state inspection ---

// get reads from the tracker directly: inspecting the state is not a call
// the agent made, so it does not show in Actions or Count.
func get[T runtime.Object](c *Cluster, gvr schema.GroupVersionResource, ns, name string) T {
	obj, err := c.Tracker().Get(gvr, ns, name)
	if err != nil {
		panic(err)
	}
	return obj.(T)
}

func (c *Cluster) Deployment(ns, name string) *appsv1.Deployment {
	return get[*appsv1.Deployment](c, appsv1.SchemeGroupVersion.WithResource("deployments"), ns, name)
}

func (c *Cluster) StatefulSet(ns, name string) *appsv1.StatefulSet {
	return get[*appsv1.StatefulSet](c, appsv1.SchemeGroupVersion.WithResource("statefulsets"), ns, name)
}

func (c *Cluster) DaemonSet(ns, name string) *appsv1.DaemonSet {
	return get[*appsv1.DaemonSet](c, appsv1.SchemeGroupVersion.WithResource("daemonsets"), ns, name)
}

func (c *Cluster) Node(name string) *corev1.Node {
	return get[*corev1.Node](c, corev1.SchemeGroupVersion.WithResource("nodes"), "", name)
}

func (c *Cluster) PodExists(ns, name string) bool {
	_, err := c.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), ns, name)
	return err == nil
}

// Patches lists the successful patches, e.g. "deployment/payments/api" or
// "node/worker-1".
func (c *Cluster) Patches() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.patches...)
}

// Evictions lists the evicted pods as "ns/name".
func (c *Cluster) Evictions() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.evictions...)
}

// Count returns how many calls with this verb and resource were made, e.g.
// Count("list", "nodes") or Count("create", "selfsubjectaccessreviews").
func (c *Cluster) Count(verb, resource string) int {
	n := 0
	for _, a := range c.Actions() {
		if a.Matches(verb, resource) {
			n++
		}
	}
	return n
}
