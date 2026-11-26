package executor

import (
	"fmt"
	"regexp"
	"strings"
)

var defaultDangerousPatterns = []string{
	`(?i)(^|[;&|\s])rm\s+(-[a-zA-Z]*[rf][a-zA-Z]*\s+)*((/(\*|\s|$))|(/(etc|usr|bin|sbin|boot|lib|lib64|var)(/\*?|\s|$))|--no-preserve-root)`,
	`(?i)(^|[;&|\s])mkfs(\.[a-z0-9]+)?\b`,
	`(?i)(^|[;&|\s])dd\b.*\bof=/dev/`,
	`(?i)>\s*/dev/(sd|hd|nvme|vd|xvd)[a-z0-9]*`,
	`:\(\)\s*\{\s*:\|\:&\s*\}\s*;`,
	`(?i)(^|[;&|\s])(shutdown|reboot|poweroff|halt)\b`,
	`(?i)(^|[;&|\s])init\s+[06]\b`,
	`(?i)(^|[;&|\s])(chmod|chown)\s+(-R|--recursive)\s+\S+\s+/(\*|\s|$)`,
	`/dev/(tcp|udp)/`,
	`(?i)(curl|wget)\s+[^|]*\|\s*(sh|bash|zsh|python|perl)\b`,
}

var readOnlyAllowedCommands = map[string]struct{}{
	"ps": {}, "top": {}, "htop": {}, "df": {}, "du": {}, "free": {},
	"uptime": {}, "w": {}, "who": {}, "last": {}, "ss": {}, "netstat": {},
	"ip": {}, "ifconfig": {}, "route": {}, "ping": {}, "traceroute": {},
	"dig": {}, "nslookup": {}, "host": {}, "cat": {}, "head": {}, "tail": {},
	"grep": {}, "egrep": {}, "fgrep": {}, "rg": {}, "awk": {}, "cut": {},
	"sort": {}, "uniq": {}, "wc": {}, "tr": {}, "stat": {}, "ls": {},
	"find": {}, "lsof": {}, "uname": {}, "hostname": {}, "id": {},
	"env": {}, "printenv": {}, "date": {}, "timedatectl": {}, "vmstat": {},
	"iostat": {}, "mpstat": {}, "sar": {}, "dmesg": {}, "lsblk": {},
	"blkid": {}, "echo": {}, "pwd": {}, "which": {}, "whereis": {},
	"file": {}, "md5sum": {}, "sha256sum": {}, "journalctl": {},
	"systemctl": {}, "docker": {}, "kubectl": {}, "sysctl": {}, "curl": {},
	"sed": {},
}

// CommandGuard enforces safety rules on commands before execution.
type CommandGuard struct {
	dangerous []*regexp.Regexp
}

// NewCommandGuard constructs a CommandGuard with built-in and custom regex patterns.
func NewCommandGuard(extraPatterns []string) (*CommandGuard, error) {
	all := make([]string, 0, len(defaultDangerousPatterns)+len(extraPatterns))
	all = append(all, defaultDangerousPatterns...)
	all = append(all, extraPatterns...)

	compiled := make([]*regexp.Regexp, 0, len(all))
	for _, pat := range all {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("invalid blocked command pattern %q: %w", pat, err)
		}
		compiled = append(compiled, re)
	}
	return &CommandGuard{dangerous: compiled}, nil
}

// Validate checks a command against dangerous blacklists.
func (g *CommandGuard) Validate(cmd string) error {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" {
		return fmt.Errorf("command must not be empty")
	}
	if g == nil {
		return nil
	}
	for _, re := range g.dangerous {
		if re.MatchString(trimmed) {
			return fmt.Errorf("command blocked by safety policy (matched %q)", re.String())
		}
	}
	return nil
}

// ValidateReadOnly enforces strict read-only inspection commands for AI read-only mode.
func (g *CommandGuard) ValidateReadOnly(cmd string) error {
	if err := g.Validate(cmd); err != nil {
		return err
	}
	trimmed := strings.TrimSpace(cmd)
	if strings.ContainsAny(trimmed, "\n\r`") || strings.Contains(trimmed, "$(") {
		return fmt.Errorf("read-only mode forbids multiline or subshell command substitution")
	}
	if hasUnquotedRedirect(trimmed) {
		return fmt.Errorf("read-only mode forbids output redirection")
	}

	segments := splitShellSegments(trimmed)
	if len(segments) == 0 {
		return fmt.Errorf("command must not be empty")
	}
	for _, seg := range segments {
		fields := splitFieldsRespectQuotes(seg)
		if len(fields) == 0 {
			continue
		}
		base := baseCommandName(fields[0])
		if _, ok := readOnlyAllowedCommands[base]; !ok {
			return fmt.Errorf("command %q is not allowed in AI read-only mode", base)
		}
		if err := validateReadOnlySubcommand(base, fields[1:]); err != nil {
			return err
		}
	}
	return nil
}

func validateReadOnlySubcommand(base string, args []string) error {
	switch base {
	case "systemctl":
		if len(args) == 0 {
			return fmt.Errorf("systemctl requires a read-only subcommand")
		}
		switch args[0] {
		case "status", "is-active", "is-enabled", "list-units", "list-unit-files", "show":
			return nil
		default:
			return fmt.Errorf("systemctl subcommand %q is not read-only", args[0])
		}
	case "docker":
		if len(args) == 0 {
			return fmt.Errorf("docker requires a read-only subcommand")
		}
		switch args[0] {
		case "ps", "logs", "inspect", "stats", "images", "info", "version":
			return nil
		default:
			return fmt.Errorf("docker subcommand %q is not read-only", args[0])
		}
	case "kubectl":
		if len(args) == 0 {
			return fmt.Errorf("kubectl requires a read-only subcommand")
		}
		switch args[0] {
		case "get", "describe", "logs", "top", "version":
			return nil
		default:
			return fmt.Errorf("kubectl subcommand %q is not read-only", args[0])
		}
	case "find":
		for _, a := range args {
			if a == "-delete" || a == "-exec" || a == "-execdir" || a == "-ok" || a == "-okdir" {
				return fmt.Errorf("find flag %q is forbidden in read-only mode", a)
			}
		}
	case "sed":
		for _, a := range args {
			if a == "-i" || strings.HasPrefix(a, "-i") || a == "--in-place" || strings.HasPrefix(a, "--in-place=") {
				return fmt.Errorf("sed in-place editing is forbidden in read-only mode")
			}
		}
	case "sysctl":
		for _, a := range args {
			if a == "-w" || strings.Contains(a, "=") {
				return fmt.Errorf("sysctl write operation is forbidden in read-only mode")
			}
		}
	case "curl":
		for i := 0; i < len(args); i++ {
			a := args[i]
			switch a {
			case "-d", "--data", "--data-raw", "--data-binary", "-F", "--form", "-T", "--upload-file", "-o", "--output", "-O", "--remote-name":
				return fmt.Errorf("curl flag %q is forbidden in read-only mode", a)
			case "-X", "--request":
				if i+1 < len(args) {
					m := strings.ToUpper(args[i+1])
					if m != "GET" && m != "HEAD" {
						return fmt.Errorf("curl HTTP method %q is forbidden in read-only mode", m)
					}
				}
			}
		}
	}
	return nil
}

func baseCommandName(token string) string {
	if idx := strings.LastIndex(token, "/"); idx >= 0 {
		return token[idx+1:]
	}
	return token
}

func hasUnquotedRedirect(s string) bool {
	var inSingle, inDouble, escaped bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && !inSingle {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if !inSingle && !inDouble && (c == '>' || c == '<') {
			return true
		}
	}
	return false
}

func splitShellSegments(s string) []string {
	var res []string
	var cur strings.Builder
	var inSingle, inDouble, escaped bool

	flush := func() {
		seg := strings.TrimSpace(cur.String())
		if seg != "" {
			res = append(res, seg)
		}
		cur.Reset()
	}

	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			continue
		}
		if c == '\\' && !inSingle {
			cur.WriteByte(c)
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			cur.WriteByte(c)
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			cur.WriteByte(c)
			continue
		}
		if !inSingle && !inDouble {
			if c == ';' || c == '|' || c == '&' {
				flush()
				if i+1 < len(s) && ((c == '|' && s[i+1] == '|') || (c == '&' && s[i+1] == '&')) {
					i++
				}
				continue
			}
		}
		cur.WriteByte(c)
	}
	flush()
	return res
}

func splitFieldsRespectQuotes(s string) []string {
	var fields []string
	var cur strings.Builder
	var inSingle, inDouble, escaped bool
	hasToken := false

	flush := func() {
		if hasToken {
			fields = append(fields, cur.String())
			cur.Reset()
			hasToken = false
		}
	}

	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			hasToken = true
			continue
		}
		if c == '\\' && !inSingle {
			escaped = true
			hasToken = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			hasToken = true
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			hasToken = true
			continue
		}
		if !inSingle && !inDouble && (c == ' ' || c == '\t') {
			flush()
			continue
		}
		cur.WriteByte(c)
		hasToken = true
	}
	flush()
	return fields
}
