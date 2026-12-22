package quantity

import "testing"

func TestParseCPU(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"500m", 500},
		{"2", 2000},
		{"1.5", 1500},
		{"0.25", 250},
	}
	for _, tc := range cases {
		got, err := ParseCPU(tc.in)
		if err != nil {
			t.Fatalf("ParseCPU(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseCPU(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
	for _, bad := range []string{"", "0", "-1", "2x", "abc", "0m"} {
		if _, err := ParseCPU(bad); err == nil {
			t.Fatalf("expected error for ParseCPU(%q)", bad)
		}
	}
}

func TestParseMemory(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"512Mi", 512 * 1024 * 1024},
		{"4Gi", 4 * 1024 * 1024 * 1024},
		{"1.5Gi", 1536 * 1024 * 1024},
		{"1000M", 1_000_000_000},
		{"2G", 2_000_000_000},
		{"4294967296", 4294967296},
	}
	for _, tc := range cases {
		got, err := ParseMemory(tc.in)
		if err != nil {
			t.Fatalf("ParseMemory(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseMemory(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
	for _, bad := range []string{"", "0", "-4Gi", "4GB", "nope"} {
		if _, err := ParseMemory(bad); err == nil {
			t.Fatalf("expected error for ParseMemory(%q)", bad)
		}
	}
}
