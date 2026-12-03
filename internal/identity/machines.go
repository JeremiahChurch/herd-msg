package identity

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"regexp"
)

type Machine struct {
	ID      string `json:"id"`
	Label   string `json:"label"`
	Target  string `json:"target"`
	Enabled bool   `json:"enabled"`
	// Aliases are other saved names for the same SSH target, such as the
	// herdr-core name of a machine herdr classic also saved.
	Aliases []string `json:"-"`
}

// Machines merges saved machines from herdr classic and herdr-core. Either
// backend alone is enough; entries for the same SSH target collapse into one,
// keeping the herdr classic label and adding the herdr-core name as an alias.
func Machines(ctx context.Context) ([]Machine, error) {
	classic, classicErr := classicMachines(ctx)
	core, coreErr := coreMachines(ctx)
	if classicErr != nil && coreErr != nil {
		return nil, errors.New("cannot read saved machines; run herdr machine list --json or hc machine ls --json")
	}
	return mergeMachines(classic, core), nil
}
func mergeMachines(classic, core []Machine) []Machine {
	out := append([]Machine{}, classic...)
	for _, m := range core {
		merged := false
		for i := range out {
			if out[i].Target == m.Target && out[i].Enabled == m.Enabled {
				out[i].Aliases = append(out[i].Aliases, m.Label, m.ID)
				merged = true
				break
			}
		}
		if !merged {
			out = append(out, m)
		}
	}
	return out
}
func classicMachines(ctx context.Context) ([]Machine, error) {
	data, e := exec.CommandContext(ctx, "herdr", "machine", "list", "--json").Output()
	if e != nil {
		return nil, errors.New("cannot read saved herdr machines; run herdr machine list --json")
	}
	var machines []Machine
	if e = json.Unmarshal(data, &machines); e != nil {
		return nil, errors.New("invalid herdr machine list")
	}
	return machines, nil
}
func coreMachines(ctx context.Context) ([]Machine, error) {
	cmd, e := hcCommand(ctx, "", "machine", "ls", "--json")
	if e != nil {
		return nil, e
	}
	data, e := cmd.Output()
	if e != nil {
		return nil, errors.New("cannot read saved herdr-core machines; run hc machine ls --json")
	}
	return parseCoreMachines(data)
}
func parseCoreMachines(data []byte) ([]Machine, error) {
	var r struct {
		Machines []struct {
			ID     string `json:"id"`
			Name   string `json:"name"`
			Target string `json:"target"`
			Via    bool   `json:"via"`
		} `json:"machines"`
	}
	if e := json.Unmarshal(data, &r); e != nil || r.Machines == nil {
		return nil, errors.New("invalid herdr-core machine list")
	}
	out := []Machine{}
	for _, m := range r.Machines {
		// A via machine's target is a command, not an SSH destination.
		out = append(out, Machine{ID: m.ID, Label: m.Name, Target: sshTarget(m.Target), Enabled: !m.Via})
	}
	return out, nil
}

// hostPort matches an hc destination with an explicit port, such as
// user@10.0.0.7:2222 or [::1]:2222. OpenSSH reads host:port as a host name.
var hostPort = regexp.MustCompile(`^([^@\s/]+@)?([^:@\[\]\s/]+|\[[0-9A-Fa-f:.]+\]):([0-9]{1,5})$`)

// sshTarget keeps an hc destination's port by rewriting it as an ssh:// URI,
// which OpenSSH accepts wherever it takes a destination.
func sshTarget(target string) string {
	if hostPort.MatchString(target) {
		return "ssh://" + target
	}
	return target
}
func FindMachine(machines []Machine, name string) (Machine, error) {
	var found []Machine
	for _, m := range machines {
		if !m.Enabled {
			continue
		}
		match := m.Label == name || m.ID == name || m.Target == name
		for _, alias := range m.Aliases {
			match = match || alias == name
		}
		if match {
			found = append(found, m)
		}
	}
	if len(found) != 1 {
		return Machine{}, errors.New("saved machine is missing, disabled or ambiguous; run herdr machine list --json or hc machine ls --json")
	}
	return found[0], nil
}
