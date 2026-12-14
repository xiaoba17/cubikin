package main

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"time"

	"cubikin/internal/localapi"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	instanceKind = "Sandbox"
	poolKind     = "SandboxWarmPool"
	finalizer    = "cubikin.io/cleanup"
)

func object(kind string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "cubikin.io", Version: "v1alpha1", Kind: kind})
	return u
}

type requester interface {
	Request(context.Context, string, string, any, any) error
}
type reconciler struct {
	client.Client
	kind     string
	api      requester
	interval time.Duration
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	u := object(r.kind)
	if err := r.Get(ctx, req.NamespacedName, u); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	uid := url.PathEscape(string(u.GetUID()))
	path := "/claims/" + uid
	if r.kind == poolKind {
		path = "/pools/" + uid
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if u.GetDeletionTimestamp() != nil {
		if !controllerutil.ContainsFinalizer(u, finalizer) {
			return ctrl.Result{}, nil
		}
		if err := r.api.Request(ctx, "DELETE", path, nil, nil); err != nil {
			return ctrl.Result{}, err
		}
		controllerutil.RemoveFinalizer(u, finalizer)
		return ctrl.Result{}, r.Update(ctx, u)
	}
	// Persist deletion responsibility before creating anything externally.
	if controllerutil.AddFinalizer(u, finalizer) {
		return ctrl.Result{Requeue: true}, r.Update(ctx, u)
	}
	status, err := r.ensure(ctx, u, path)
	if err != nil {
		status = map[string]any{"phase": "Pending", "message": err.Error()}
		if previous, ok, _ := unstructured.NestedString(u.Object, "status", "sandboxID"); ok {
			status["sandboxID"] = previous
		}
	}
	status["observedGeneration"] = u.GetGeneration()
	if !reflect.DeepEqual(u.Object["status"], status) {
		u.Object["status"] = status
		if e := r.Status().Update(ctx, u); e != nil {
			return ctrl.Result{}, e
		}
	}
	// Runtime errors get controller-runtime's bounded exponential retry.
	// Successful reconciles still poll, e.g. after cubikind has restarted.
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: r.interval}, nil
}

func (r *reconciler) ensure(ctx context.Context, u *unstructured.Unstructured, path string) (map[string]any, error) {
	// The CRDs require the resource fields and supply defaults for the others.
	str := func(field string) string { v, _, _ := unstructured.NestedString(u.Object, "spec", field); return v }
	num := func(field string) int { v, _, _ := unstructured.NestedInt64(u.Object, "spec", field); return int(v) }
	spec := sandbox.Spec{Template: str("template"), Resources: sandbox.Resources{CPU: num("cpu"), MemoryMiB: num("memoryMiB")}}
	if r.kind == instanceKind {
		in := localapi.Claim{Spec: spec, Snapshot: str("snapshot"), DesiredState: sandbox.State(str("desiredState"))}
		var sb sandbox.Sandbox
		if err := r.api.Request(ctx, "PUT", path, in, &sb); err != nil {
			return nil, err
		}
		return map[string]any{"phase": string(sb.State), "sandboxID": sb.ID}, nil
	}
	in := scheduler.PoolSpec{Request: scheduler.Request{Spec: spec, Snapshot: str("snapshot")}, Replicas: num("replicas")}
	if err := r.api.Request(ctx, "PUT", path, in, nil); err != nil {
		return nil, err
	}
	var pools []scheduler.PoolStatus
	if err := r.api.Request(ctx, "GET", "/pools", nil, &pools); err != nil {
		return nil, err
	}
	for _, p := range pools {
		if p.Name == string(u.GetUID()) {
			phase := "Scaling"
			if p.Ready == in.Replicas && !p.Building {
				phase = "Ready"
			}
			return map[string]any{"phase": phase, "readyReplicas": int64(p.Ready), "message": p.LastError}, nil
		}
	}
	return nil, fmt.Errorf("pool %s missing after reconcile", u.GetUID())
}
