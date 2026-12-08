package durable

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// Health is what the cluster itself says about an object. Known is false when it
// says nothing either way: that is not the same as healthy.
type Health struct {
	Known   bool
	Healthy bool
	Detail  string
}

// ObjectChecker reads an object, given as "Kind/name", and judges it.
type ObjectChecker func(ctx context.Context, namespace, object string) (Health, error)

// NewObjectChecker checks objects with cfg's rights (read only).
func NewObjectChecker(cfg *rest.Config) (ObjectChecker, error) {
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	disco, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, namespace, object string) (Health, error) {
		kind, name, ok := strings.Cut(object, "/")
		if !ok || kind == "" || name == "" {
			return Health{Detail: "no object to check"}, nil
		}
		lists, err := disco.ServerPreferredResources()
		if err != nil && len(lists) == 0 {
			return Health{}, err
		}
		for _, list := range lists {
			gv, err := kschema.ParseGroupVersion(list.GroupVersion)
			if err != nil {
				continue
			}
			for _, r := range list.APIResources {
				if !strings.EqualFold(r.Kind, kind) || strings.Contains(r.Name, "/") {
					continue
				}
				res := dyn.Resource(gv.WithResource(r.Name))
				var u *unstructured.Unstructured
				if r.Namespaced {
					u, err = res.Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
				} else {
					u, err = res.Get(ctx, name, metav1.GetOptions{})
				}
				if apierrors.IsNotFound(err) {
					return Health{Detail: object + " is not there"}, nil
				}
				if apierrors.IsForbidden(err) {
					return Health{Detail: "not allowed to read " + object}, nil
				}
				if err != nil {
					return Health{}, err
				}
				return judge(u), nil
			}
		}
		return Health{Detail: "unknown kind " + kind}, nil
	}, nil
}

// judge reads the status the object's own controller wrote.
func judge(u *unstructured.Unstructured) Health {
	what := u.GetKind() + "/" + u.GetName()
	if u.GetDeletionTimestamp() != nil {
		return Health{Known: true, Detail: what + " is being deleted"}
	}
	num := func(fields ...string) int64 {
		n, _, _ := unstructured.NestedInt64(u.Object, fields...)
		return n
	}
	if seen := num("status", "observedGeneration"); seen != 0 && seen < u.GetGeneration() {
		return Health{Known: true, Detail: what + " has a change its controller has not seen"}
	}
	switch u.GetKind() {
	case "Deployment", "StatefulSet":
		want, found, _ := unstructured.NestedInt64(u.Object, "spec", "replicas")
		if !found {
			want = 1
		}
		ready := num("status", "readyReplicas")
		updated := num("status", "updatedReplicas")
		return Health{Known: true, Healthy: ready >= want && updated >= want,
			Detail: fmt.Sprintf("%s: %d of %d ready, %d up to date", what, ready, want, updated)}
	case "DaemonSet":
		want, ready := num("status", "desiredNumberScheduled"), num("status", "numberReady")
		return Health{Known: true, Healthy: ready >= want, Detail: fmt.Sprintf("%s: %d of %d ready", what, ready, want)}
	case "Pod":
		if phase, _, _ := unstructured.NestedString(u.Object, "status", "phase"); phase == "Succeeded" {
			return Health{Known: true, Healthy: true, Detail: what + " succeeded"}
		}
	}
	conditions, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, want := range []string{"Ready", "Available"} {
		for _, c := range conditions {
			m, ok := c.(map[string]any)
			if !ok || m["type"] != want {
				continue
			}
			detail := fmt.Sprintf("%s: %s=%v", what, want, m["status"])
			if msg, _ := m["message"].(string); msg != "" && m["status"] != "True" {
				detail += ", " + truncate(msg, 200)
			}
			return Health{Known: true, Healthy: m["status"] == "True", Detail: detail}
		}
	}
	return Health{Detail: what + " reports no readiness"}
}
