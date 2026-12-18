package server

import (
	"errors"
	"fmt"
	"strings"
)

// command is one parsed client request, such as SET cart:user42 shoes.
type command struct {
	name  string
	key   string
	value string
}

// parseCommand turns one line of client input into a command.
// The value of a SET is everything after the key, so it may contain spaces.
// One pair of surrounding double quotes is removed from the value.
func parseCommand(line string) (command, error) {
	name, rest, _ := strings.Cut(strings.TrimSpace(line), " ")
	key, value, hasValue := strings.Cut(strings.TrimSpace(rest), " ")
	cmd := command{
		name:  strings.ToUpper(name),
		key:   key,
		value: unquote(strings.TrimSpace(value)),
	}

	switch cmd.name {
	case "":
		return command{}, errors.New("empty command")
	case "GET", "DEL":
		if key == "" || hasValue {
			return command{}, fmt.Errorf("usage: %s <key>", cmd.name)
		}
	case "SET":
		if key == "" || !hasValue {
			return command{}, errors.New("usage: SET <key> <value>")
		}
	case "STATUS":
		if key != "" {
			return command{}, errors.New("usage: STATUS")
		}
	default:
		return command{}, fmt.Errorf("unknown command %q", name)
	}
	return cmd, nil
}

// unquote removes one pair of surrounding double quotes, if present.
func unquote(s string) string {
	if len(s) >= 2 && strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		return s[1 : len(s)-1]
	}
	return s
}
