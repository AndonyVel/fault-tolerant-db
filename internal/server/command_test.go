package server

import "testing"

func TestParseCommandValid(t *testing.T) {
	tests := []struct {
		line string
		want command
	}{
		{"GET cart:user42", command{name: "GET", key: "cart:user42"}},
		{"get cart:user42", command{name: "GET", key: "cart:user42"}},
		{"DEL cart:user42", command{name: "DEL", key: "cart:user42"}},
		{"SET cart:user42 shoes", command{name: "SET", key: "cart:user42", value: "shoes"}},
		{`SET cart:user42 "shoes"`, command{name: "SET", key: "cart:user42", value: "shoes"}},
		{"SET note hello world", command{name: "SET", key: "note", value: "hello world"}},
		{`SET empty ""`, command{name: "SET", key: "empty", value: ""}},
		{"  GET k  \r", command{name: "GET", key: "k"}},
		{"status", command{name: "STATUS"}},
	}
	for _, tt := range tests {
		got, err := parseCommand(tt.line)
		if err != nil {
			t.Errorf("parseCommand(%q) returned error: %v", tt.line, err)
			continue
		}
		if got != tt.want {
			t.Errorf("parseCommand(%q) = %+v, want %+v", tt.line, got, tt.want)
		}
	}
}

func TestParseCommandInvalid(t *testing.T) {
	lines := []string{
		"",
		"   ",
		"GET",
		"GET a b",
		"DEL",
		"SET",
		"SET key",
		"FLY away",
		"STATUS extra",
	}
	for _, line := range lines {
		if _, err := parseCommand(line); err == nil {
			t.Errorf("parseCommand(%q) returned no error, want one", line)
		}
	}
}
