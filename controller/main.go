// cubikin-controller reconciles namespaced Kubernetes objects on one cubikind host.
package main

import (
	"flag"
	"log"
	"time"

	"cubikin/internal/localapi"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func newManager(config *rest.Config, api requester, interval time.Duration, namePrefix string) (ctrl.Manager, error) {
	m, err := ctrl.NewManager(config, ctrl.Options{Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	if err != nil {
		return nil, err
	}
	for _, kind := range []string{instanceKind, poolKind} {
		r := &reconciler{Client: m.GetClient(), api: api, kind: kind, interval: interval}
		if err := ctrl.NewControllerManagedBy(m).Named(namePrefix + kind).For(object(kind)).WithOptions(controller.Options{MaxConcurrentReconciles: 4}).Complete(r); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func main() {
	socket := flag.String("socket", localapi.DefaultSocket(), "local cubikind socket")
	interval := flag.Duration("sync", 10*time.Second, "poll local state for changes")
	flag.Parse()
	if *interval <= 0 {
		log.Fatal("sync must be positive")
	}
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	api := localapi.NewClient(*socket)
	defer api.CloseIdleConnections()
	m, err := newManager(ctrl.GetConfigOrDie(), api, *interval, "")
	if err != nil {
		log.Fatal(err)
	}
	if err := m.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Fatal(err)
	}
}
