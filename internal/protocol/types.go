// Package protocol defines the messages exchanged between agent and backend
// (see protocol/protocol.md in the thumbops/spec repository).
package protocol

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Action types allowed by protocol v1.
const (
	ActionRolloutRestart = "rollout-restart"
	ActionScale          = "scale"
	ActionCordon         = "cordon"
	ActionUncordon       = "uncordon"
	ActionDrain          = "drain"
)

// ActionTypes lists all known action types.
var ActionTypes = []string{ActionRolloutRestart, ActionScale, ActionCordon, ActionUncordon, ActionDrain}

// IsNodeAction reports whether the action targets a node instead of a workload.
func IsNodeAction(t string) bool {
	return t == ActionCordon || t == ActionUncordon || t == ActionDrain
}

// IsWorkloadAction reports whether the action targets a workload
// (Deployment, StatefulSet or DaemonSet).
func IsWorkloadAction(t string) bool {
	return t == ActionRolloutRestart || t == ActionScale
}

// Workload kinds for rollout-restart and scale.
const (
	KindDeployment  = "Deployment"
	KindStatefulSet = "StatefulSet"
	KindDaemonSet   = "DaemonSet"
)

// WorkloadKinds lists all known workload kinds.
var WorkloadKinds = []string{KindDeployment, KindStatefulSet, KindDaemonSet}

// WorkloadKindsFor lists the kinds an action type can act on: a DaemonSet
// runs one pod per eligible node and has no replica count to scale.
func WorkloadKindsFor(t string) []string {
	switch t {
	case ActionRolloutRestart:
		return WorkloadKinds
	case ActionScale:
		return []string{KindDeployment, KindStatefulSet}
	}
	return nil
}

// Workload is the target of a rollout-restart or scale.
type Workload struct {
	Kind, Namespace, Name string
}

// String names the workload in messages, e.g. "statefulset payments/db".
func (w Workload) String() string {
	return strings.ToLower(w.Kind) + " " + w.Namespace + "/" + w.Name
}

// ResolveWorkload reads the target of a workload action from its params:
// kind (Deployment when missing) and name, or the older deployment field,
// valid only for a Deployment. The error explains why the params are not
// acceptable; the action must then be rejected.
func ResolveWorkload(a Action) (Workload, error) {
	p := a.Params
	w := Workload{Kind: p.Kind, Namespace: p.Namespace, Name: p.Name}
	if w.Kind == "" {
		w.Kind = KindDeployment
	}
	if !slices.Contains(WorkloadKinds, w.Kind) {
		return w, fmt.Errorf("unknown workload kind %q", p.Kind)
	}
	if !slices.Contains(WorkloadKindsFor(a.Type), w.Kind) {
		return w, fmt.Errorf("action %q does not apply to a %s", a.Type, w.Kind)
	}
	if p.Deployment != "" {
		if w.Kind != KindDeployment {
			return w, fmt.Errorf("the deployment parameter names a Deployment, but kind is %s", w.Kind)
		}
		if w.Name != "" && w.Name != p.Deployment {
			return w, fmt.Errorf("the name (%q) and deployment (%q) parameters differ", w.Name, p.Deployment)
		}
		w.Name = p.Deployment
	}
	if w.Namespace == "" || w.Name == "" {
		return w, fmt.Errorf("namespace and name parameters are required")
	}
	return w, nil
}

// Possible outcomes of an action.
const (
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusRejected  = "rejected"
)

type RegisterRequest struct {
	CSR               string `json:"csr"`
	AgentVersion      string `json:"agent_version"`
	KubernetesVersion string `json:"kubernetes_version"`
	ClusterUID        string `json:"cluster_uid"`
}

type RegisterResponse struct {
	ClusterID   string    `json:"cluster_id"`
	Certificate string    `json:"certificate"`
	CAChain     string    `json:"ca_chain"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type CertificateRequest struct {
	CSR string `json:"csr"`
}

type CertificateResponse struct {
	Certificate string    `json:"certificate"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type NodeCount struct {
	Ready int `json:"ready"`
	Total int `json:"total"`
}

type HeartbeatRequest struct {
	AgentVersion      string          `json:"agent_version"`
	KubernetesVersion string          `json:"kubernetes_version"`
	Nodes             NodeCount       `json:"nodes"`
	Permissions       map[string]bool `json:"permissions"`
	// WorkloadPermissions is, for rollout-restart and scale, the RBAC
	// permission per workload kind. Sending it also tells the backend that
	// the agent understands the kind and name params.
	WorkloadPermissions map[string]map[string]bool `json:"workload_permissions,omitempty"`
	LastActionID        string                     `json:"last_action_id,omitempty"`
}

type PollConfig struct {
	IntervalSeconds int `json:"interval_seconds"`
	WaitSeconds     int `json:"wait_seconds"`
}

type HeartbeatResponse struct {
	ServerTime      time.Time  `json:"server_time"`
	Poll            PollConfig `json:"poll"`
	MinAgentVersion string     `json:"min_agent_version"`
}

// Params holds the parameters already resolved by the backend from the runbook
// and the user's choices in the app.
type Params struct {
	Namespace string `json:"namespace,omitempty"`
	// Kind and Name name the workload of rollout-restart and scale; Kind
	// is Deployment when empty. Deployment is the older form of Name, valid
	// only for a Deployment: see ResolveWorkload.
	Kind               string `json:"kind,omitempty"`
	Name               string `json:"name,omitempty"`
	Deployment         string `json:"deployment,omitempty"`
	Node               string `json:"node,omitempty"`
	Replicas           *int   `json:"replicas,omitempty"`
	TimeoutSeconds     int    `json:"timeout_seconds,omitempty"`
	DeleteEmptyDirData bool   `json:"delete_emptydir_data,omitempty"`
}

type Action struct {
	ActionID    string    `json:"action_id"`
	Type        string    `json:"type"`
	Params      Params    `json:"params"`
	Runbook     string    `json:"runbook,omitempty"`
	RequestedBy string    `json:"requested_by,omitempty"`
	ApprovedBy  []string  `json:"approved_by,omitempty"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type ActionsResponse struct {
	Actions         []Action `json:"actions"`
	StatusRequested bool     `json:"status_requested,omitempty"`
}

type Result struct {
	Status     string         `json:"status"`
	StartedAt  time.Time      `json:"started_at"`
	FinishedAt time.Time      `json:"finished_at"`
	Message    string         `json:"message"`
	Details    map[string]any `json:"details,omitempty"`
}

// Progress is the intermediate state of a long action (today only drain),
// sent with POST /v1/agent/actions/{id}/progress. For drain, Details has
// "evicted", "remaining" and "blocked" (at most 20 {"pod", "reason"}).
type Progress struct {
	UpdatedAt time.Time      `json:"updated_at"`
	Message   string         `json:"message"`
	Details   map[string]any `json:"details,omitempty"`
}

// ClusterStatus is the compact summary sent with PUT /v1/agent/status
// (components.schemas.ClusterStatus in the contract).
type ClusterStatus struct {
	CollectedAt time.Time      `json:"collected_at"`
	Resources   Resources      `json:"resources"`
	Nodes       NodesSummary   `json:"nodes"`
	Workloads   WorkloadsState `json:"workloads"`
	Truncated   bool           `json:"truncated"`
}

type Resources struct {
	CPU    CPUUsage    `json:"cpu"`
	Memory MemoryUsage `json:"memory"`
}

// Used fields are null without metrics-server; the agent does not read
// metrics yet, so they are always null.
type CPUUsage struct {
	AllocatableM int64  `json:"allocatable_m"`
	RequestedM   int64  `json:"requested_m"`
	UsedM        *int64 `json:"used_m"`
}

type MemoryUsage struct {
	AllocatableMiB int64  `json:"allocatable_mib"`
	RequestedMiB   int64  `json:"requested_mib"`
	UsedMiB        *int64 `json:"used_mib"`
}

type NodesSummary struct {
	Total    int          `json:"total"`
	Ready    int          `json:"ready"`
	Cordoned int          `json:"cordoned"`
	Items    []NodeStatus `json:"items"`
}

type NodeStatus struct {
	Name          string   `json:"name"`
	Ready         bool     `json:"ready"`
	Unschedulable bool     `json:"unschedulable"`
	Conditions    []string `json:"conditions"`
	CPU           struct {
		AllocatableM int64 `json:"allocatable_m"`
		RequestedM   int64 `json:"requested_m"`
	} `json:"cpu"`
	Memory struct {
		AllocatableMiB int64 `json:"allocatable_mib"`
		RequestedMiB   int64 `json:"requested_mib"`
	} `json:"memory"`
}

type WorkloadsState struct {
	UnhealthyPods       []UnhealthyPod       `json:"unhealthy_pods"`
	DegradedDeployments []DegradedDeployment `json:"degraded_deployments"`
}

type UnhealthyPod struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Reason    string `json:"reason"`
	Restarts  int32  `json:"restarts"`
}

type DegradedDeployment struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Ready     int32  `json:"ready"`
	Desired   int32  `json:"desired"`
}
