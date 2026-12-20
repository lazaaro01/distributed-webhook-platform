package kindenv

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadEnvDoesNotExecuteValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	input := "# config\nADMIN_TOKEN='12345678901234567890123456789012'\nENCRYPTION_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\nOTHER=$(false)\n"
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readEnv(path)
	if err != nil {
		t.Fatal(err)
	}
	if got["OTHER"] != "$(false)" || len(got["ADMIN_TOKEN"]) != 32 {
		t.Fatal("assignment not read literally")
	}
	if err := os.WriteFile(path, []byte("ADMIN_TOKEN=short"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readEnv(path); err == nil {
		t.Fatal("invalid secrets accepted")
	}
}
func TestObjectsHandlesTypedListsAndImageUpdates(t *testing.T) {
	stream, err := objects([]byte(`{"kind":"Namespace","metadata":{"name":"one"}} {"kind":"Service","metadata":{"name":"two"}}`))
	if err != nil || len(stream) != 2 {
		t.Fatal("kubectl JSON stream not decoded", err)
	}
	for _, kind := range []string{"List", "PodList", "DeploymentList"} {
		got, err := objects([]byte(`{"kind":"` + kind + `","items":[]}`))
		if err != nil || len(got) != 0 {
			t.Fatalf("%s: %v", kind, err)
		}
	}
	got, err := objects([]byte(`{"kind":"Job","metadata":{"name":"migrate"},"spec":{"template":{"spec":{"containers":[{"image":"webhook-platform:kind"}]}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	setImage(got[0], "webhook-platform:version-1")
	spec := got[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if spec["containers"].([]any)[0].(map[string]any)["image"] != "webhook-platform:version-1" {
		t.Fatal("image not updated")
	}
}
