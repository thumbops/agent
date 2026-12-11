package actions

import (
	"context"
	"encoding/json"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/thumbops/agent/internal/protocol"
)

// workloadObj holds what rollout-restart and scale read from a Deployment,
// StatefulSet or DaemonSet.
type workloadObj struct {
	annotations map[string]string
	replicas    *int32 // nil in DaemonSets
	onDelete    bool   // updateStrategy OnDelete (StatefulSets and DaemonSets)
}

func (e *Executor) getWorkload(ctx context.Context, w protocol.Workload) (workloadObj, error) {
	apps := e.Kube.AppsV1()
	opts := metav1.GetOptions{}
	switch w.Kind {
	case protocol.KindDeployment:
		d, err := apps.Deployments(w.Namespace).Get(ctx, w.Name, opts)
		if err != nil {
			return workloadObj{}, err
		}
		return workloadObj{annotations: d.Annotations, replicas: d.Spec.Replicas}, nil
	case protocol.KindStatefulSet:
		s, err := apps.StatefulSets(w.Namespace).Get(ctx, w.Name, opts)
		if err != nil {
			return workloadObj{}, err
		}
		return workloadObj{annotations: s.Annotations, replicas: s.Spec.Replicas,
			onDelete: s.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType}, nil
	case protocol.KindDaemonSet:
		d, err := apps.DaemonSets(w.Namespace).Get(ctx, w.Name, opts)
		if err != nil {
			return workloadObj{}, err
		}
		return workloadObj{annotations: d.Annotations,
			onDelete: d.Spec.UpdateStrategy.Type == appsv1.OnDeleteDaemonSetStrategyType}, nil
	}
	return workloadObj{}, fmt.Errorf("unknown workload kind %q", w.Kind)
}

// patchWorkload applies a JSON merge patch to a Deployment, StatefulSet or
// DaemonSet.
func (e *Executor) patchWorkload(ctx context.Context, w protocol.Workload, patch map[string]any) error {
	data, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	apps, opts := e.Kube.AppsV1(), metav1.PatchOptions{}
	switch w.Kind {
	case protocol.KindDeployment:
		_, err = apps.Deployments(w.Namespace).Patch(ctx, w.Name, types.MergePatchType, data, opts)
	case protocol.KindStatefulSet:
		_, err = apps.StatefulSets(w.Namespace).Patch(ctx, w.Name, types.MergePatchType, data, opts)
	case protocol.KindDaemonSet:
		_, err = apps.DaemonSets(w.Namespace).Patch(ctx, w.Name, types.MergePatchType, data, opts)
	default:
		err = fmt.Errorf("unknown workload kind %q", w.Kind)
	}
	return err
}

// patchNode applies a JSON merge patch to a node.
func (e *Executor) patchNode(ctx context.Context, node string, patch map[string]any) error {
	data, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = e.Kube.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, data, metav1.PatchOptions{})
	return err
}
