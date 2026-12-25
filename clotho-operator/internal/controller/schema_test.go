package controller

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	crdvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"sigs.k8s.io/yaml"

	clothov1alpha1 "github.com/brettnesbitt/clotho/api/v1alpha1"
)

// The schema is what the API server believes, and it drops a field it does not
// know without a word. These read the file the way the server does, with its own
// code, so that a field added to the Go types and forgotten here fails a test
// and not a deploy.

func pipelineSchema(t *testing.T) *apiextensions.JSONSchemaProps {
	t.Helper()
	raw, err := os.ReadFile("../../config/crd/bases/core.clotho.run_pipelines.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v1crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(raw, &v1crd); err != nil {
		t.Fatal(err)
	}
	apiextensionsv1.SetDefaults_CustomResourceDefinition(&v1crd)
	apiextensionsv1.SetDefaults_CustomResourceDefinitionSpec(&v1crd.Spec)
	// what the server fills in once it has stored one
	v1crd.Status.StoredVersions = []string{v1crd.Spec.Versions[0].Name}
	var crd apiextensions.CustomResourceDefinition
	if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(&v1crd, &crd, nil); err != nil {
		t.Fatal(err)
	}
	if errs := crdvalidation.ValidateCustomResourceDefinition(t.Context(), &crd); len(errs) > 0 {
		t.Fatalf("the API server would refuse this schema: %v", errs.ToAggregate())
	}
	// a schema every version shares is lifted out of the versions
	if crd.Spec.Validation != nil {
		return crd.Spec.Validation.OpenAPIV3Schema
	}
	return crd.Spec.Versions[0].Schema.OpenAPIV3Schema
}

func scheduledManifest(schedule string) map[string]any {
	var u map[string]any
	doc := `{"apiVersion":"core.clotho.run/v1alpha1","kind":"Pipeline","metadata":{"name":"a","namespace":"b"},
	  "spec":{"replicas":1,"runtime":"native","mode":"once","gitRepository":"https://example.test/a.git","reference":"main","path":"p","schedule":` + schedule + `}}`
	if err := json.Unmarshal([]byte(doc), &u); err != nil {
		panic(err)
	}
	return u
}

func TestAManifestsTimeLimitAndOverlapSurviveTheServer(t *testing.T) {
	schema := pipelineSchema(t)
	structural, err := structuralschema.NewStructural(schema)
	if err != nil {
		t.Fatal(err)
	}
	validator, _, err := validation.NewSchemaValidator(schema)
	if err != nil {
		t.Fatal(err)
	}
	for schedule, ok := range map[string]bool{
		`{"mode":"cron","cron":"*/5 * * * *","deadlineSeconds":900,"overlap":"skip"}`: true,
		`{"mode":"cron","cron":"*/5 * * * *","overlap":"replace"}`:                    true,
		`{"mode":"cron","cron":"*/5 * * * *"}`:                                        true,
		`{"mode":"cron","cron":"*/5 * * * *","deadlineSeconds":0}`:                    false,
		`{"mode":"cron","cron":"*/5 * * * *","overlap":"queue"}`:                      false,
	} {
		given := scheduledManifest(schedule)
		kept := scheduledManifest(schedule)
		pruning.Prune(kept, structural, true)
		if !reflect.DeepEqual(given, kept) {
			t.Errorf("%s: the server would drop part of it and keep %v", schedule, kept["spec"])
		}
		if errs := validation.ValidateCustomResource(nil, given, validator); (len(errs) == 0) != ok {
			t.Errorf("%s: accepted %v, wanted %v (%v)", schedule, len(errs) == 0, ok, errs.ToAggregate())
		}
	}
}

func TestTheSchemaHasEveryFieldOfThePipelineTheOperatorReads(t *testing.T) {
	spec := pipelineSchema(t).Properties["spec"]
	have := func(p apiextensions.JSONSchemaProps) []string {
		var names []string
		for name := range p.Properties {
			names = append(names, name)
		}
		sort.Strings(names)
		return names
	}
	want := func(v any) []string {
		var names []string
		for typ, i := reflect.TypeOf(v), 0; i < typ.NumField(); i++ {
			if name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]; name != "" && name != "-" {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		return names
	}
	if h, w := have(spec), want(clothov1alpha1.PipelineSpec{}); !reflect.DeepEqual(h, w) {
		t.Errorf("spec: the schema has %v and the operator reads %v", h, w)
	}
	if h, w := have(spec.Properties["schedule"]), want(clothov1alpha1.ScheduleSpec{}); !reflect.DeepEqual(h, w) {
		t.Errorf("spec.schedule: the schema has %v and the operator reads %v", h, w)
	}
}
