/*
Copyright 2025 Flant JSC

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

package main

import (
	"context"
	"fmt"
	"os"
	goruntime "runtime"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	d8commonapi "github.com/deckhouse/sds-common-lib/api/v1alpha1"
	"github.com/deckhouse/sds-common-lib/logger"
	commonmonitoring "github.com/deckhouse/sds-common-lib/monitoring"
	"github.com/deckhouse/sds-common-lib/monitoring/metricsauth"
	"github.com/deckhouse/sds-common-lib/webhookserver"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/config"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/controller"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/kubutils"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/webhooks/handlers"
)

var (
	resourcesSchemeFuncs = []func(*apiruntime.Scheme) error{
		d8commonapi.AddToScheme,
		v1alpha1.AddToScheme,
		clientgoscheme.AddToScheme,
		v1.AddToScheme,
	}
)

func newWebhookClient(mgr manager.Manager) (client.Client, error) {
	return client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme()})
}

func main() {
	ctx := context.Background()

	cfgParams, err := config.NewConfig()
	if err != nil {
		// NewConfig returns nil on error, so the next line -- cfgParams.Loglevel --
		// used to panic on a nil pointer and bury the message printed here.
		fmt.Printf("unable to create the config: %v\n", err)
		os.Exit(1)
	}

	baseLog, err := logger.NewLogger(cfgParams.Loglevel)
	if err != nil {
		fmt.Printf("unable to create NewLogger, err: %v\n", err)
		os.Exit(1)
	}
	ctrl.SetLogger(baseLog.GetLogger())
	log := baseLog.Named("main")

	log.Info(fmt.Sprintf("go Version:%s ", goruntime.Version()))
	log.Info(fmt.Sprintf("OS/Arch:Go OS/Arch:%s/%s ", goruntime.GOOS, goruntime.GOARCH))

	log.Info("CfgParams has been successfully created")
	log.Info(fmt.Sprintf("%s = %s", logger.EnvLogLevel, cfgParams.Loglevel))
	log.Info(fmt.Sprintf("%s = %s", commonmonitoring.EnvMetricsBindAddress, cfgParams.MetricsBindAddress))
	log.Info(fmt.Sprintf("%s = %s", config.ScanInterval, cfgParams.ScanInterval))
	log.Info(fmt.Sprintf("%s = %t", config.LeaderElectionEnvName, cfgParams.LeaderElection))
	log.Info(fmt.Sprintf("%s = %s", config.LeaderElectionNamespaceEnvName, cfgParams.LeaderElectionNamespace))
	log.Info(fmt.Sprintf("%s = %s", config.LeaderElectionIDEnvName, cfgParams.LeaderElectionID))
	log.Info(fmt.Sprintf("%s = %s", config.AgentNamespaceEnvName, cfgParams.AgentNamespace))
	log.Info(fmt.Sprintf("%s = %s", config.MissingBlockDeviceRetentionHours, cfgParams.MissingBlockDeviceRetention))
	log.Info(fmt.Sprintf("%s = %s", config.MissingNodeGracePeriodMinutes, cfgParams.MissingNodeGracePeriod))

	kConfig, err := kubutils.KubernetesDefaultConfigCreate()
	if err != nil {
		// Without a config the manager cannot be built at all; continuing only moved
		// the failure a few lines down, to a message that does not name the cause.
		log.Error("unable to KubernetesDefaultConfigCreate", logger.Err(err))
		os.Exit(1)
	}
	log.Info("kubernetes config has been successfully created.")

	scheme := apiruntime.NewScheme()
	for _, f := range resourcesSchemeFuncs {
		err := f(scheme)
		if err != nil {
			log.Error("unable to add scheme to func", logger.Err(err))
			os.Exit(1)
		}
	}
	log.Info("successfully read scheme CR")

	agentPodSelector, err := labels.Parse(config.AgentPodLabelSelector)
	if err != nil {
		log.Error("unable to parse the agent pod label selector", logger.Err(err))
		os.Exit(1)
	}

	managerOpts := manager.Options{
		Scheme:                  scheme,
		Logger:                  baseLog.GetLogger(),
		Metrics:                 metricsauth.ApplyFromEnv(server.Options{BindAddress: cfgParams.MetricsBindAddress}),
		HealthProbeBindAddress:  cfgParams.HealthProbeBindAddress,
		LeaderElection:          cfgParams.LeaderElection,
		LeaderElectionID:        cfgParams.LeaderElectionID,
		LeaderElectionNamespace: cfgParams.LeaderElectionNamespace,
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&v1.Pod{}: {
					Namespaces: map[string]cache.Config{cfgParams.AgentNamespace: {}},
					Label:      agentPodSelector,
				},
			},
		},
	}

	mgr, err := manager.New(kConfig, managerOpts)
	if err != nil {
		log.Error("unable to manager.New", logger.Err(err))
		os.Exit(1)
	}
	log.Info("successfully created kubernetes manager")

	metrics := monitoring.GetMetrics(cfgParams.NodeName)
	// Read from the manager's cache, which the watchers below fill anyway.
	if err := crmetrics.Registry.Register(monitoring.NewThinPoolDuplicateNames(mgr.GetCache())); err != nil {
		log.Error("unable to register the thin pool duplicate names metric", logger.Err(err))
		os.Exit(1)
	}
	// What the agents are expected to report, kept by the controller so that the
	// alerts on a missing agent survive the agent's own series.
	if err := crmetrics.Registry.Register(monitoring.NewLVGExpectations(mgr.GetCache())); err != nil {
		log.Error("unable to register the LVMVolumeGroup expectation metrics", logger.Err(err))
		os.Exit(1)
	}
	err = controller.RunSdsInfraWatcher(mgr, *cfgParams, metrics, baseLog)
	if err != nil {
		log.Error("unable to run SdsInfraWatcher controller", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunLVGConditionsWatcher(mgr, *cfgParams, baseLog)
	if err != nil {
		log.Error("unable to run LVGConditionsWatcher controller", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunLVGReadyMetric(mgr, baseLog)
	if err != nil {
		log.Error("unable to register the LVMVolumeGroup readiness metric", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunThinPoolOutsideSpecMetric(mgr, baseLog)
	if err != nil {
		log.Error("unable to register the metric of volumes in thin pools outside the spec", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunLLVDeletionHeldMetric(mgr, baseLog)
	if err != nil {
		log.Error("unable to register the metric of LVMLogicalVolumes whose deletion is held", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunLVGStatusWatcher(mgr, baseLog)
	if err != nil {
		log.Error("unable to run LVGConfigurationWatcher controller", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunBlockDeviceLabelsWatcher(mgr, baseLog, *cfgParams)
	if err != nil {
		log.Error("unable to run BlockDeviceWatcher controller", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunLVMVolumeGroupSetWatcher(mgr, baseLog, *cfgParams, metrics)
	if err != nil {
		log.Error("unable to run RunLVMVolumeGroupSetWatcher controller", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunBlockDeviceNodeGC(mgr, baseLog, *cfgParams)
	if err != nil {
		log.Error("unable to run RunBlockDeviceNodeGC", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunMissingNodeRelease(mgr, baseLog, *cfgParams, metrics)
	if err != nil {
		log.Error("unable to run RunMissingNodeRelease", logger.Err(err))
		os.Exit(1)
	}

	err = controller.RunUnplacedVolumesReporter(mgr, baseLog)
	if err != nil {
		log.Error("unable to run RunUnplacedVolumesReporter", logger.Err(err))
		os.Exit(1)
	}

	webhookOpts, webhooksEnabled, err := webhookserver.OptionsFromEnv()
	if err != nil {
		log.Error("unable to read the webhook server configuration", logger.Err(err))
		os.Exit(1)
	}
	if webhooksEnabled {
		cl, err := newWebhookClient(mgr)
		if err != nil {
			log.Error("unable to create the Kubernetes client for the webhooks", logger.Err(err))
			os.Exit(1)
		}
		hs, err := handlers.Handlers(baseLog.Named("webhooks"), cl, os.Getenv(handlers.FileDevicesDirectoryEnv))
		if err != nil {
			log.Error("unable to create the webhook handlers", logger.Err(err))
			os.Exit(1)
		}
		if err = webhookserver.Add(mgr, webhookOpts, hs); err != nil {
			log.Error("unable to add the webhook server", logger.Err(err))
			os.Exit(1)
		}
		log.Info("serving the admission webhooks", "port", webhookOpts.Port, "certDir", webhookOpts.CertDir)
	}

	if err = mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Error("unable to mgr.AddHealthzCheck", logger.Err(err))
		os.Exit(1)
	}
	log.Info("successfully AddHealthzCheck")

	if err = mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Error("unable to mgr.AddReadyzCheck", logger.Err(err))
		os.Exit(1)
	}
	log.Info("successfully AddReadyzCheck")

	err = mgr.Start(ctx)
	if err != nil {
		log.Error("unable to mgr.Start", logger.Err(err))
		os.Exit(1)
	}

	log.Info("successfully starts the manager")
}
