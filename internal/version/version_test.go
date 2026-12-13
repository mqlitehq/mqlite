package version

import "testing"

func TestReported(t *testing.T) {
	orig := BuildVersion
	t.Cleanup(func() { BuildVersion = orig })

	BuildVersion = ""
	if got := Reported(); got != Version {
		t.Fatalf("Reported() with empty BuildVersion = %q, want %q", got, Version)
	}

	BuildVersion = "   \t  "
	if got := Reported(); got != Version {
		t.Fatalf("Reported() with whitespace BuildVersion = %q, want %q", got, Version)
	}

	BuildVersion = " 0.4.4-demo.abc1234 "
	if got := Reported(); got != "0.4.4-demo.abc1234" {
		t.Fatalf("Reported() with override = %q, want %q", got, "0.4.4-demo.abc1234")
	}
}
