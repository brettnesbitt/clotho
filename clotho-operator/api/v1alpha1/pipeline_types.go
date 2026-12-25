package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PipelineRuntime defines whether the pipeline runs as a WASM module (SpinApp) or a native container (Deployment).
// +kubebuilder:validation:Enum=wasm;native
type PipelineRuntime string

const (
	// PipelineRuntimeWasm runs the pipeline as a SpinApp via SpinKube.
	PipelineRuntimeWasm PipelineRuntime = "wasm"

	// PipelineRuntimeNative runs the pipeline as a standard Kubernetes Deployment.
	PipelineRuntimeNative PipelineRuntime = "native"
)

// PipelineMode defines the execution model for a pipeline.
// +kubebuilder:validation:Enum=stream;once;batch
type PipelineMode string

const (
	// PipelineModeStream processes records continuously from a source (e.g. Kafka, MQTT).
	// Telemetry: time-bucket aggregation, DLQ inbox, lifecycle log.
	PipelineModeStream PipelineMode = "stream"

	// PipelineModeOnce processes a single request/payload (webhook-style).
	// Telemetry: discrete execution records with duration, status, logs.
	PipelineModeOnce PipelineMode = "once"

	// PipelineModeBatch processes a finite set of records in one run.
	// Telemetry: discrete execution records with duration, records in/out, status.
	PipelineModeBatch PipelineMode = "batch"
)

// PipelineSpec defines the desired state of Pipeline
type PipelineSpec struct {
	// Runtime selects the execution target: "wasm" (SpinApp) or "native" (Deployment).
	// +kubebuilder:default:="wasm"
	// +kubebuilder:validation:Enum=wasm;native
	Runtime PipelineRuntime `json:"runtime,omitempty"`

	// Mode is the execution model for this pipeline.
	// Determines how telemetry is stored and displayed.
	// +kubebuilder:default:="stream"
	// +kubebuilder:validation:Enum=stream;once;batch
	Mode PipelineMode `json:"mode,omitempty"`

	// 1. Source Control (The "Code")
	// If provided, the Clotho Builder will clone, compile, and push to the internal registry.
	// If omitted and Image is provided, the builder is skipped entirely (Tier 2: BYOR).
	// +optional
	GitRepository string `json:"gitRepository,omitempty"`

	// Reference is the branch, tag, or commit. Defaults to "main".
	// +kubebuilder:default:="main"
	Reference string `json:"reference,omitempty"`

	// GitCredentialsSecret is the name of a Secret containing git credentials.
	// The secret should have a "token" key with a GitHub PAT or similar token.
	// +optional
	GitCredentialsSecret string `json:"gitCredentialsSecret,omitempty"`

	// Path is the subdirectory within the repository containing the pipeline code.
	// Use this for monorepos where the Cargo.toml is not at the root.
	// +optional
	Path string `json:"path,omitempty"`

	// Image is the OCI image reference for the built pipeline.
	// For Tier 1 (builder): populated automatically after build completes.
	// For Tier 2 (BYOR): set by the user to skip the builder entirely.
	// +optional
	Image string `json:"image,omitempty"`

	// ImagePullSecrets is a list of references to secrets for pulling from private registries.
	// Only needed for Tier 2 (BYOR) when the image is in a private external registry (GCP, AWS, etc).
	// These are passed through to the SpinApp so Kubernetes can authenticate the pull.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Build defines external image builder configuration (Tier 1.5).
	// When specified, the operator triggers builds on external services (e.g., Cloud Build)
	// instead of building locally in-cluster. The operator watches for build completion
	// and pulls the resulting image from the specified registry.
	// +optional
	Build *ImageBuildSpec `json:"build,omitempty"`

	// 2. Runtime Configuration (The "Variables")
	// Defines environment variables and secret injections.
	// +optional
	Config []ConfigVar `json:"config,omitempty"`

	// 3. Compute Requirements (The "Iron")
	// Defines CPU/Memory limits. If not set, defaults to a "Tiny" profile.
	// +kubebuilder:default:={requests: {cpu: "5m", memory: "32Mi"}, limits: {cpu: "100m", memory: "128Mi"}}
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// 4. Operational Policy (The "Guardrails")
	// Defines timeouts, retries, and scaling constraints.
	// +optional
	Policy PolicySpec `json:"policy,omitempty"`

	// replicas is the desired number of replicas.
	// +kubebuilder:default:=1
	Replicas int32 `json:"replicas,omitempty"`

	// 5. Schedule (The "When")
	// Defines how and when the operator invokes this pipeline.
	// If omitted, defaults to "trigger" mode (on-demand only via API).
	// +optional
	Schedule *ScheduleSpec `json:"schedule,omitempty"`

	// 6. DAG Stages (The "Topology")
	// Defines multi-stage pipeline topology for DAG-based pipelines.
	// When stages are defined, the operator creates separate workloads for each stage.
	// +optional
	Stages []PipelineStage `json:"stages,omitempty"`

	// 7. Message Bus Configuration (The "Glue")
	// Defines the message bus used for inter-stage communication.
	// +optional
	MessageBus *MessageBusSpec `json:"messageBus,omitempty"`
}

// PipelineStage defines a single stage in a DAG pipeline
type PipelineStage struct {
	// Name is the unique identifier for this stage within the pipeline.
	Name string `json:"name"`

	// Entrypoint is the binary name for this stage.
	// For native runtime: the compiled binary name (e.g. "ingestor", "worker").
	// For wasm runtime: the component name within the Spin app.
	Entrypoint string `json:"entrypoint"`

	// Replicas is the number of replicas for this stage.
	// +kubebuilder:default:=1
	Replicas int32 `json:"replicas,omitempty"`

	// DependsOn defines which stages must complete before this stage can start.
	// This creates the DAG edges.
	// +optional
	DependsOn []string `json:"dependsOn,omitempty"`

	// Resources defines compute requirements for this stage.
	// If not set, inherits from the parent pipeline spec.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Config defines environment variables specific to this stage.
	// Merged with the parent pipeline config.
	// +optional
	Config []ConfigVar `json:"config,omitempty"`

	// Schedule defines when this stage should be invoked.
	// Only valid for entry stages (no dependsOn).
	// +optional
	Schedule *ScheduleSpec `json:"schedule,omitempty"`
}

// MessageBusSpec defines the message bus configuration for inter-stage communication
type MessageBusSpec struct {
	// Type specifies the message bus implementation.
	// +kubebuilder:default:="nats-jetstream"
	// +kubebuilder:validation:Enum=nats-jetstream;kafka;redis-streams
	Type string `json:"type"`

	// ClusterRef references a NATS/Kafka/Redis cluster in the same namespace.
	// +optional
	ClusterRef string `json:"clusterRef,omitempty"`

	// Config defines additional configuration for the message bus.
	// +optional
	Config map[string]string `json:"config,omitempty"`
}

// ScheduleSpec defines when the operator invokes a pipeline.
type ScheduleSpec struct {
	// Mode: "trigger" (on-demand), "interval" (every N seconds), or "cron" (cron expression).
	// +kubebuilder:default:="trigger"
	// +kubebuilder:validation:Enum=trigger;interval;cron
	Mode string `json:"mode"`

	// Interval is the duration between invocations (e.g. "30s", "5m", "1h").
	// Only used when mode is "interval".
	// +optional
	Interval string `json:"interval,omitempty"`

	// Cron is a standard cron expression (e.g. "0 9 * * *").
	// Only used when mode is "cron".
	// +optional
	Cron string `json:"cron,omitempty"`

	// DeadlineSeconds ends a run that takes longer, so that one that hangs
	// cannot hold up the runs after it. No limit when not set.
	// Only used when mode is "cron".
	// +optional
	// +kubebuilder:validation:Minimum=1
	DeadlineSeconds int64 `json:"deadlineSeconds,omitempty"`

	// Overlap is what a tick does while the last run has not ended: "skip" it,
	// "replace" the last run with a new one, or "allow" both. "skip" when not
	// set. A run whose node has died never ends, deadline or not, so under
	// "skip" nothing runs again until somebody deletes it.
	// Only used when mode is "cron".
	// +optional
	// +kubebuilder:validation:Enum=skip;replace;allow
	Overlap string `json:"overlap,omitempty"`
}

// ConfigVar allows injecting values or secrets into the runtime
type ConfigVar struct {
	// Name of the environment variable (e.g. "DB_PASSWORD")
	Name string `json:"name"`

	// Value is a literal string value (e.g. "production")
	// +optional
	Value string `json:"value,omitempty"`

	// ValueFrom allows selecting a key from a Secret or ConfigMap
	// +optional
	ValueFrom *ConfigVarSource `json:"valueFrom,omitempty"`
}

type ConfigVarSource struct {
	// Selects a key from a Secret in the same namespace
	// +optional
	SecretKeyRef *corev1.SecretKeySelector `json:"secretKeyRef,omitempty"`
}

// PolicySpec defines operational constraints
type PolicySpec struct {
	// TimeoutSeconds: Max execution time before the worker is killed.
	// +kubebuilder:default:=30
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// MaxRetries: How many times to retry on failure.
	// +kubebuilder:default:=3
	MaxRetries int32 `json:"maxRetries,omitempty"`
}

// ImageBuildSpec defines external image builder configuration.
// When specified, the operator triggers builds on external services
// (e.g., Cloud Build, GitHub Actions, etc.) instead of building locally in-cluster.
type ImageBuildSpec struct {
	// Builder specifies the external build service to use.
	// +kubebuilder:validation:Enum=cloudbuild;github-actions;gitlab-ci;tekton;custom
	Builder string `json:"builder"`

	// Registry is the target image registry where the built image will be pushed.
	// Example: "gcr.io/my-project/clotho-pipelines"
	Registry string `json:"registry"`

	// CredentialsSecret is the name of a Secret containing registry credentials.
	// The secret should have:
	//   - "username" and "password" keys for basic auth
	//   - OR "token" key for token-based auth (e.g., GCP service account JSON)
	// +optional
	CredentialsSecret string `json:"credentialsSecret,omitempty"`

	// ServiceAccountSecret is the name of a Secret containing the external builder's
	// service account credentials (e.g., Cloud Build service account key).
	// The secret format depends on the builder type:
	//   - cloudbuild: GCP service account JSON key
	//   - github-actions: GitHub PAT with repo and workflow scopes
	//   - gitlab-ci: GitLab CI/CD token
	// +optional
	ServiceAccountSecret string `json:"serviceAccountSecret,omitempty"`

	// BuildArgs are additional arguments passed to the build process.
	// For Cloud Build, these become substitution variables (_KEY=value).
	// +optional
	BuildArgs map[string]string `json:"buildArgs,omitempty"`

	// Dockerfile is the path to the Dockerfile (for container builds).
	// Defaults to "Dockerfile" in the repository root.
	// +kubebuilder:default:="Dockerfile"
	// +optional
	Dockerfile string `json:"dockerfile,omitempty"`

	// Timeout is the maximum time to wait for the external build to complete.
	// Defaults to "10m".
	// +kubebuilder:default:="10m"
	// +optional
	Timeout string `json:"timeout,omitempty"`

	// MaxBuildRetries is the maximum number of times the operator will retry a
	// failed build before marking the pipeline as BuildFailed and giving up.
	// Set to 0 to disable retries entirely.
	// +kubebuilder:default:=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +optional
	MaxBuildRetries int32 `json:"maxBuildRetries,omitempty"`

	// BuildBackoffBase is the base duration for exponential backoff between retries.
	// Each retry waits BuildBackoffBase * 2^(attempt-1), capped at 30 minutes.
	// Examples: "30s", "1m", "5m". Defaults to "1m".
	// +kubebuilder:default:="1m"
	// +optional
	BuildBackoffBase string `json:"buildBackoffBase,omitempty"`

	// PollInterval enables periodic polling of the upstream git ref. When set,
	// the operator checks the remote SHA for spec.reference every PollInterval
	// and clears spec.image to trigger a rebuild if the SHA has moved since the
	// last successful build. Leave empty to disable polling (the operator will
	// only rebuild when spec.reference or spec.image change, or the Pipeline
	// is deleted and recreated). Examples: "5m", "15m", "1h".
	// Currently supports GitHub via the REST API
	// (https://api.github.com/repos/{owner}/{repo}/commits/{ref}).
	// +optional
	PollInterval string `json:"pollInterval,omitempty"`
}

// PipelineStatus defines the observed state of Pipeline
type PipelineStatus struct {
	// Phase: Pending, Provisioning, Running, Failed
	Phase string `json:"phase,omitempty"`

	// Conditions provides detailed reasons for the current state
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Message provides a human-readable explanation of the current phase or error state.
	Message string `json:"message,omitempty"`

	// URL is the public endpoint if exposed
	URL string `json:"url,omitempty"`

	// ObservedGeneration represents the .metadata.generation that the condition was set based upon.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// LastInvocation is the timestamp of the last scheduled invocation.
	// Used by the scheduler to determine when the next invocation should occur.
	// +optional
	LastInvocation *metav1.Time `json:"lastInvocation,omitempty"`

	// BuildFailures is the number of consecutive build failures for this pipeline.
	// Reset to 0 on a successful build. Used for exponential backoff.
	// +optional
	BuildFailures int32 `json:"buildFailures,omitempty"`

	// LastBuiltSHA is the git commit SHA that spec.image was built from. Only
	// populated when spec.build.pollInterval is set. Compared against the live
	// upstream SHA on each poll to decide whether to rebuild.
	// +optional
	LastBuiltSHA string `json:"lastBuiltSHA,omitempty"`

	// LastPollTime is the timestamp of the last upstream git HEAD check.
	// +optional
	LastPollTime *metav1.Time `json:"lastPollTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Runtime",type=string,JSONPath=`.spec.runtime`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.spec.mode`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Pipeline is the Schema for the pipelines API
type Pipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PipelineSpec   `json:"spec,omitempty"`
	Status PipelineStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PipelineList contains a list of Pipeline
type PipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Pipeline `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Pipeline{}, &PipelineList{})
}
