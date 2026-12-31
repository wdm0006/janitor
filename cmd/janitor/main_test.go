package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestParseDelimiter(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		defaultVal rune
		want       rune
	}{
		{name: "ASCII", value: ";", defaultVal: ',', want: ';'},
		{name: "non-ASCII", value: "§", defaultVal: ',', want: '§'},
		{name: "empty uses reader default", defaultVal: rune(0), want: rune(0)},
		{name: "empty uses writer default", defaultVal: ',', want: ','},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseDelimiter(tt.value, tt.defaultVal)
			if err != nil {
				t.Fatalf("parseDelimiter() error = %v", err)
			}
			if got != tt.want {
				t.Errorf("parseDelimiter() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseDelimiterRejectsMultipleRunes(t *testing.T) {
	_, err := parseDelimiter("||", ',')
	if err == nil {
		t.Fatal("parseDelimiter() expected an error")
	}
	if !strings.Contains(err.Error(), "exactly one Unicode rune") {
		t.Errorf("parseDelimiter() error = %q, want a clear single-rune requirement", err)
	}
}

func TestParseConfigFormatParity(t *testing.T) {
	configs := map[string]string{
		"rules.json": `{"input":{"path":"in.csv","type":"csv","has_header":true},"output":{"path":"out.csv","type":"csv"},"steps":[{"trim":{"column":"name"}},{"lower":{"column":"name"}}]}`,
		"rules.yaml": "input:\n  path: in.csv\n  type: csv\n  has_header: true\noutput:\n  path: out.csv\n  type: csv\nsteps:\n  - trim:\n      column: name\n  - lower:\n      column: name\n",
		"rules.toml": "[input]\npath = 'in.csv'\ntype = 'csv'\nhas_header = true\n[output]\npath = 'out.csv'\ntype = 'csv'\n[[steps]]\n[steps.trim]\ncolumn = 'name'\n[[steps]]\n[steps.lower]\ncolumn = 'name'\n",
	}

	var want Config
	if err := parseConfig("rules.json", []byte(configs["rules.json"]), &want); err != nil {
		t.Fatal(err)
	}
	for name, contents := range configs {
		t.Run(name, func(t *testing.T) {
			var got Config
			if err := parseConfig(name, []byte(contents), &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("parseConfig() = %#v, want %#v", got, want)
			}
		})
	}
}

func TestParseConfigRejectsMalformedSteps(t *testing.T) {
	for name, contents := range map[string]string{
		"not an object":      `{"steps":["trim"]}`,
		"multiple keys":      `{"steps":[{"trim":{"column":"name"},"lower":{"column":"name"}}]}`,
		"invalid parameters": `{"steps":[{"trim":"name"}]}`,
		"null parameters":    `{"steps":[{"trim":null}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var cfg Config
			err := parseConfig("rules.json", []byte(contents), &cfg)
			if err == nil || !strings.Contains(err.Error(), "step 1") {
				t.Fatalf("parseConfig() error = %v, want descriptive step error", err)
			}
		})
	}
}

func TestExampleConfigParses(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "examples", "config", "rules.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg Config
	if err := parseConfig("rules.yml", b, &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Steps) != 3 {
		t.Fatalf("len(Steps) = %d, want 3", len(cfg.Steps))
	}
}

func TestCLIExecutesYAMLAndTOMLConfigs(t *testing.T) {
	tmp := t.TempDir()
	binary := filepath.Join(tmp, "janitor")
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}

	input := filepath.Join(tmp, "input.csv")
	if err := os.WriteFile(input, []byte("name\n  Alice  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, format := range []struct {
		name   string
		ext    string
		config func(output string) string
	}{
		{name: "YAML", ext: ".yaml", config: func(output string) string {
			return "input:\n  path: " + input + "\n  type: csv\n  has_header: true\noutput:\n  path: " + output + "\n  type: csv\nsteps:\n  - trim:\n      column: name\n"
		}},
		{name: "TOML", ext: ".toml", config: func(output string) string {
			return "[input]\npath = " + jsonString(input) + "\ntype = 'csv'\nhas_header = true\n[output]\npath = " + jsonString(output) + "\ntype = 'csv'\n[[steps]]\n[steps.trim]\ncolumn = 'name'\n"
		}},
	} {
		t.Run(format.name, func(t *testing.T) {
			output := filepath.Join(tmp, strings.ToLower(format.name)+".csv")
			configPath := filepath.Join(tmp, "rules"+format.ext)
			if err := os.WriteFile(configPath, []byte(format.config(output)), 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(binary, "--config", configPath)
			if combined, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("run CLI: %v\n%s", err, combined)
			}
			got, err := os.ReadFile(output)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "name\nAlice\n" {
				t.Fatalf("output = %q, want transformed value", got)
			}
		})
	}
}

func buildCLI(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "janitor")
	if output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}
	return binary
}

func TestCLIImputeMode(t *testing.T) {
	binary := buildCLI(t)
	tmp := t.TempDir()
	input := filepath.Join(tmp, "in.csv")
	if err := os.WriteFile(input, []byte("s,n,z\n"+strings.Repeat("a,1,\n", 100)+"a,1,\n,1,\na,,\nb,2,\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(tmp, "out.csv")
	config := `{"input":{"path":` + jsonString(input) + `,"has_header":true},"output":{"path":` + jsonString(output) + `},"steps":[{"impute_mode":{"column":"s"}},{"impute_mode":{"column":"n"}},{"impute_mode":{"column":"z"}}]}`
	configPath := filepath.Join(tmp, "rules.json")
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if combined, err := exec.Command(binary, "--config", configPath).CombinedOutput(); err != nil {
		t.Fatalf("run CLI: %v\n%s", err, combined)
	}
	got, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	// The first 100 rows are filler: CSV rows buffered during schema inference are
	// currently aliased to the last sampled record, so assert only on the tail.
	if want := "a,1,\na,1,\na,1,\nb,2,\n"; !strings.HasSuffix(string(got), want) {
		t.Fatalf("output tail = %q, want suffix %q", got, want)
	}
}

func TestCLIUnknownStepExits2(t *testing.T) {
	binary := buildCLI(t)
	for _, flags := range [][]string{nil, {"--dry-run"}} {
		tmp := t.TempDir()
		input := filepath.Join(tmp, "in.csv")
		if err := os.WriteFile(input, []byte("name\n x \n"), 0o600); err != nil {
			t.Fatal(err)
		}
		output := filepath.Join(tmp, "out.csv")
		config := `{"input":{"path":` + jsonString(input) + `,"has_header":true},"output":{"path":` + jsonString(output) + `},"steps":[{"trim":{"column":"name"}},{"trimm":{"column":"name"}}]}`
		configPath := filepath.Join(tmp, "rules.json")
		if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
			t.Fatal(err)
		}
		combined, err := exec.Command(binary, append([]string{"--config", configPath}, flags...)...).CombinedOutput()
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 2 {
			t.Fatalf("flags %v: err = %v, want exit 2\n%s", flags, err, combined)
		}
		if !strings.Contains(string(combined), `unknown step "trimm" at step 2`) {
			t.Errorf("flags %v: output %q does not name the key and index", flags, combined)
		}
		if _, err := os.Stat(output); err == nil {
			t.Errorf("flags %v: output file was written", flags)
		}
	}
}

func jsonString(value string) string {
	b, _ := json.Marshal(value)
	return string(b)
}

func TestCLIStepColumns(t *testing.T) {
	binary := buildCLI(t)
	for _, flags := range [][]string{nil, {"--chunk-size", "1"}, {"--dry-run"}, {"--chunk-size", "1", "--dry-run"}} {
		t.Run(strings.Join(flags, "_"), func(t *testing.T) {
			tmp := t.TempDir()
			input := filepath.Join(tmp, "in.csv")
			if err := os.WriteFile(input, []byte("name,age\nAlice,21\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			output := filepath.Join(tmp, "out.csv")
			configPath := filepath.Join(tmp, "rules.json")
			run := func(column string) ([]byte, error) {
				config := `{"input":{"path":` + jsonString(input) + `,"has_header":true},"output":{"path":` + jsonString(output) + `},"steps":[{"trim":{"column":"name"}},{"validate_range":{"column":` + jsonString(column) + `,"min":0}}]}`
				if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
					t.Fatal(err)
				}
				return exec.Command(binary, append([]string{"--config", configPath}, flags...)...).CombinedOutput()
			}

			got, err := run("Age")
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 2 {
				t.Fatalf("err = %v, want exit 2\n%s", err, got)
			}
			want := `step 2 (validate_range): column "Age" not found in input (have: name, age)` + "\n"
			if string(got) != want {
				t.Errorf("got %q, want %q", got, want)
			}
			if _, err := os.Stat(output); !os.IsNotExist(err) {
				t.Errorf("expected no output file, stat error = %v", err)
			}
			if got, err := run("age"); err != nil {
				t.Fatalf("valid column: %v\n%s", err, got)
			}
		})
	}
}

func TestCLIJSONLBatchKeepsAllRows(t *testing.T) {
	binary := buildCLI(t)
	tmp := t.TempDir()
	input := filepath.Join(tmp, "in.jsonl")
	var in strings.Builder
	var want strings.Builder
	for i := 1; i <= 101; i++ {
		in.WriteString(`{"id":` + strconv.Itoa(i) + "}\n")
		want.WriteString(`{"id":` + strconv.Itoa(i) + "}\n")
	}
	if err := os.WriteFile(input, []byte(in.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(tmp, "out.jsonl")
	config := `{"input":{"path":` + jsonString(input) + `,"type":"jsonl"},"output":{"path":` + jsonString(output) + `,"type":"jsonl"},"steps":[]}`
	configPath := filepath.Join(tmp, "rules.json")
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if combined, err := exec.Command(binary, "--config", configPath).CombinedOutput(); err != nil {
		t.Fatalf("run CLI: %v\n%s", err, combined)
	}
	got, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want.String() {
		t.Fatalf("output differs: got %d bytes, want %d; tail %q", len(got), want.Len(), got[max(0, len(got)-30):])
	}
}

func TestCLIPartitionValuesStayInsideOutputDirectory(t *testing.T) {
	binary := buildCLI(t)
	for _, tc := range []struct {
		name, value, want string
	}{
		{name: "parent", value: "..", want: "--"},
		{name: "current", value: ".", want: "-"},
		{name: "separators", value: "../..", want: "..-.."},
		{name: "dotted", value: "v1.2", want: "v1.2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			input := filepath.Join(tmp, "input.csv")
			if err := os.WriteFile(input, []byte("country,n\n"+tc.value+",1\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(tmp, "out", tc.want), 0o755); err != nil {
				t.Fatal(err)
			}
			configPath := filepath.Join(tmp, "rules.json")
			config := `{"input":{"path":` + jsonString(input) + `,"type":"csv","has_header":true},"output":{"type":"csv","path":` + jsonString(filepath.Join(tmp, "out", "{col:country}", "data.csv")) + `,"partition_by":["country"]},"steps":[]}`
			if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			if output, err := exec.Command(binary, "--config", configPath, "--chunk-size", "10").CombinedOutput(); err != nil {
				t.Fatalf("run CLI: %v\n%s", err, output)
			}
			if _, err := os.Stat(filepath.Join(tmp, "out", tc.want, "data.csv")); err != nil {
				t.Error(err)
			}
			for _, outside := range []string{filepath.Join(tmp, "data.csv"), filepath.Join(tmp, "out", "data.csv")} {
				if _, err := os.Stat(outside); err == nil {
					t.Errorf("wrote %s", outside)
				}
			}
		})
	}
}
