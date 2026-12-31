/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type plainReconciler struct{}

func (plainReconciler) Name() string                                      { return "plain" }
func (plainReconciler) MaxConcurrentReconciles() int                      { return 1 }
func (plainReconciler) ShouldReconcileCreate(*corev1.ConfigMap) bool      { return true }
func (plainReconciler) ShouldReconcileUpdate(_, _ *corev1.ConfigMap) bool { return true }
func (plainReconciler) Reconcile(context.Context, ReconcileRequest[*corev1.ConfigMap]) (Result, error) {
	return Result{}, nil
}

type wokenReconciler struct {
	plainReconciler
	wakeups chan event.TypedGenericEvent[*corev1.ConfigMap]
}

func (r wokenReconciler) Wakeups() <-chan event.TypedGenericEvent[*corev1.ConfigMap] {
	return r.wakeups
}

// A reconciler that other workers can wake gets its wakeups watched: each one
// enqueues the object it names, as an event of the watch would. A reconciler
// that cannot be woken gets no such watch.
func TestWokenReconcilerEnqueuesWhatItWakes(t *testing.T) {
	require.Nil(t, wakeupSource[*corev1.ConfigMap](plainReconciler{}))

	r := wokenReconciler{wakeups: make(chan event.TypedGenericEvent[*corev1.ConfigMap], 1)}
	src := wakeupSource[*corev1.ConfigMap](r)
	require.NotNil(t, src)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()
	require.NoError(t, src.Start(ctx, queue))

	r.wakeups <- event.TypedGenericEvent[*corev1.ConfigMap]{Object: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "group"}}}
	require.Eventually(t, func() bool { return queue.Len() == 1 }, 5*time.Second, 10*time.Millisecond)
	request, _ := queue.Get()
	require.Equal(t, reconcile.Request{NamespacedName: types.NamespacedName{Name: "group"}}, request)
}
