package controller

import (
	"testing"

	batchv1 "k8s.io/api/batch/v1"

	clothov1alpha1 "github.com/brettnesbitt/clotho/api/v1alpha1"
)

func scheduled(s clothov1alpha1.ScheduleSpec) *batchv1.CronJob {
	s.Mode, s.Cron = "cron", "*/5 * * * *"
	return (&PipelineReconciler{}).constructCronJob(&clothov1alpha1.Pipeline{Spec: clothov1alpha1.PipelineSpec{Schedule: &s}})
}

func TestAScheduledRunHasNoLimitAndIsWaitedForUnlessItsPipelineSaysOtherwise(t *testing.T) {
	cj := scheduled(clothov1alpha1.ScheduleSpec{})
	if d := cj.Spec.JobTemplate.Spec.ActiveDeadlineSeconds; d != nil {
		t.Errorf("a limit of %d seconds nobody asked for", *d)
	}
	if p := cj.Spec.ConcurrencyPolicy; p != batchv1.ForbidConcurrent {
		t.Errorf("overlap is %q when not set", p)
	}
}

func TestADeadlineReachesTheJobAndEachOverlapItsPolicy(t *testing.T) {
	for overlap, want := range map[string]batchv1.ConcurrencyPolicy{
		"skip": batchv1.ForbidConcurrent, "replace": batchv1.ReplaceConcurrent, "allow": batchv1.AllowConcurrent,
	} {
		cj := scheduled(clothov1alpha1.ScheduleSpec{DeadlineSeconds: 900, Overlap: overlap})
		if d := cj.Spec.JobTemplate.Spec.ActiveDeadlineSeconds; d == nil || *d != 900 {
			t.Errorf("%s: the deadline did not reach the job", overlap)
		}
		if p := cj.Spec.ConcurrencyPolicy; p != want {
			t.Errorf("%s became %q", overlap, p)
		}
	}
}
