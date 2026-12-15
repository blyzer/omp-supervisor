package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

const (
	callerTokenHeader = "X-Supervisor-Caller-Token"
	anonymousCaller   = "anonymous"
	anyCaller         = "*"
	anyMachine        = "*"
)

type callerIdentity struct {
	Name string
	Note string

	Removed bool
}

func (c callerIdentity) label() string {
	if c.Name != "" {
		return c.Name
	}
	if c.Note != "" {
		return anonymousCaller + " (" + c.Note + ")"
	}
	return anonymousCaller
}

type callerContextKey struct{}

func withCaller(ctx context.Context, caller callerIdentity) context.Context {
	return context.WithValue(ctx, callerContextKey{}, caller)
}

func callerFrom(ctx context.Context) callerIdentity {
	if ctx == nil {
		return callerIdentity{}
	}
	caller, _ := ctx.Value(callerContextKey{}).(callerIdentity)
	return caller
}

type accessPolicy struct {
	Callers map[string]*callerRule `json:"callers"`

	Anonymous *callerRule `json:"anonymous"`
}

type callerRule struct {
	TokenSHA256 []string `json:"token_sha256"`
	Description string   `json:"description"`

	Machines []string `json:"machines"`

	Models map[string][]string `json:"models"`

	Ops []string `json:"ops"`

	Tools []string `json:"tools"`

	Options []string `json:"options"`
}

type machinePolicy struct {
	Callers []string `json:"callers"`

	Models []string `json:"models"`

	Tools []string `json:"tools"`

	ModelIDs map[string]string `json:"model_ids"`

	Options []string `json:"options"`
}

func (m *machinePolicy) UnmarshalJSON(data []byte) error {
	type plain machinePolicy
	var p plain
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	*m = machinePolicy(p)
	if err := validatePatterns("callers", m.Callers); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	if err := validatePatterns("models", m.Models); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	if err := validatePatterns("options", m.Options); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	if err := validateToolCap(m.Tools); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	for vendor, id := range m.ModelIDs {
		if strings.TrimSpace(vendor) == "" || strings.TrimSpace(id) == "" {
			return fmt.Errorf("policy: model_ids needs a vendor id and a model id")
		}
	}
	return nil
}

var supervisorToolNames = []string{
	"run", "capabilities", "machines", "status", "events", "jobs", "result", "cancel", "extend", "models", "sessions", "session",
	"steer", "message", "schedule", "cron", "agents", "agent", "prompt", "ack_capture", "restore_capture", "link",
}

var cronActions = []string{"create", "list", "get", "update", "pause", "resume", "run", "delete", "history"}

func knownOp(op string) bool {
	if op == "spawn" {
		return true
	}
	if action, ok := strings.CutPrefix(op, "cron:"); ok {
		return containsString(cronActions, action)
	}
	return containsString(supervisorToolNames, op)
}

func accessPolicyPath() (string, bool) {
	if p := strings.TrimSpace(os.Getenv("SUPERVISOR_POLICY_FILE")); p != "" {
		return p, true
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", false
	}
	return filepath.Join(home, ".omp", "supervisor", "policy.json"), false
}

func loadAccessPolicy() (*accessPolicy, error) {
	path, explicit := accessPolicyPath()
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("access policy: %w", err)
	}
	var p accessPolicy
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("access policy %s: %w", path, err)
	}
	if err := p.validate(); err != nil {
		return nil, fmt.Errorf("access policy %s: %w", path, err)
	}
	return &p, nil
}

func (p *accessPolicy) validate() error {
	owner := map[string]string{}
	for _, name := range sortedCallerNames(p.Callers) {
		rule := p.Callers[name]
		if name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, " \t\r\n") || name == anonymousCaller || name == anyCaller {
			return fmt.Errorf("caller name %q is not usable", name)
		}
		if rule == nil {
			return fmt.Errorf("caller %q has no rule", name)
		}
		for i, h := range rule.TokenSHA256 {
			h = strings.ToLower(strings.TrimSpace(h))
			if raw, err := hex.DecodeString(h); err != nil || len(raw) != sha256.Size {
				return fmt.Errorf("caller %q: token_sha256 entries are hex SHA-256 digests of the token", name)
			}
			if other, taken := owner[h]; taken {
				return fmt.Errorf("callers %q and %q list the same token", other, name)
			}
			owner[h] = name
			rule.TokenSHA256[i] = h
		}
		if err := rule.validate(); err != nil {
			return fmt.Errorf("caller %q: %w", name, err)
		}
	}
	if p.Anonymous != nil {
		if len(p.Anonymous.TokenSHA256) > 0 {
			return errors.New("anonymous takes no token_sha256")
		}
		if err := p.Anonymous.validate(); err != nil {
			return fmt.Errorf("anonymous: %w", err)
		}
	}
	return nil
}

func (r *callerRule) validate() error {
	if err := validatePatterns("machines", r.Machines); err != nil {
		return err
	}
	for machine, list := range r.Models {
		if strings.TrimSpace(machine) == "" {
			return errors.New("models keys are machine ids or *")
		}
		if err := validatePatterns("models", list); err != nil {
			return err
		}
	}
	for _, op := range r.Ops {
		if !knownOp(op) {
			return fmt.Errorf("unknown op %q (tools: %s, spawn, cron:<action>)", op, strings.Join(supervisorToolNames, ", "))
		}
	}
	if err := validatePatterns("options", r.Options); err != nil {
		return err
	}
	return validateToolCap(r.Tools)
}

func validatePatterns(field string, list []string) error {
	for _, entry := range list {
		if strings.TrimSpace(entry) == "" || strings.ContainsAny(entry, " \t\r\n") {
			return fmt.Errorf("%s entry %q is not usable", field, entry)
		}
	}
	return nil
}

func validateToolCap(tools []string) error {
	if tools != nil && len(tools) == 0 {
		return errors.New("tools is empty; omit it for no cap")
	}
	for _, tool := range tools {
		if !cronToolName.MatchString(tool) {
			return fmt.Errorf("invalid tool name %q", tool)
		}
	}
	return nil
}

func sortedCallerNames(callers map[string]*callerRule) []string {
	names := make([]string, 0, len(callers))
	for name := range callers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (p *accessPolicy) callerForToken(token string) string {
	if p == nil || token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	found := ""
	for _, name := range sortedCallerNames(p.Callers) {
		for _, h := range p.Callers[name].TokenSHA256 {
			want, _ := hex.DecodeString(h)
			if subtle.ConstantTimeCompare(sum[:], want) == 1 {
				found = name
			}
		}
	}
	return found
}

func (p *accessPolicy) resolve(caller callerIdentity) callerIdentity {
	if p == nil || caller.Name == "" {
		return caller
	}
	if p.Callers[caller.Name] == nil {
		return callerIdentity{Note: "caller " + caller.Name + " is no longer configured", Removed: true}
	}
	return caller
}

func (p *accessPolicy) ruleFor(caller callerIdentity) *callerRule {
	if p == nil {
		return nil
	}
	if caller.Name != "" {
		return p.Callers[caller.Name]
	}
	return p.Anonymous
}

func identifyCaller(r *http.Request) callerIdentity {
	explicit := strings.TrimSpace(r.Header.Get(callerTokenHeader))
	bearer := bearerToken(r)
	if explicit == "" && bearer == "" {
		return callerIdentity{}
	}
	policy, err := loadAccessPolicy()
	if err != nil || policy == nil {
		return callerIdentity{}
	}
	if explicit != "" {
		if name := policy.callerForToken(explicit); name != "" {
			return callerIdentity{Name: name}
		}
		return callerIdentity{Note: "unrecognized caller token"}
	}
	return callerIdentity{Name: policy.callerForToken(bearer)}
}

func callerHTTPContext(ctx context.Context, r *http.Request) context.Context {
	return withCaller(ctx, identifyCaller(r))
}

func (r *callerRule) allowsOp(tool string, args map[string]any) bool {
	if r == nil || r.Ops == nil {
		return true
	}

	if tool == "capabilities" && (r.allowsOp("run", nil) || r.allowsOp("schedule", nil)) {
		return true
	}
	for _, op := range r.Ops {
		if op == tool || (op == "spawn" && tool == "run") {
			return true
		}
		if tool == "cron" && op == "cron:"+strings.ToLower(getStringArg(args, "action", "list")) {
			return true
		}
	}
	return false
}

func (r *callerRule) listsOp(tool string) bool {
	if r == nil || r.Ops == nil {
		return true
	}
	if tool == "capabilities" && (r.listsOp("run") || r.listsOp("schedule")) {
		return true
	}
	for _, op := range r.Ops {
		if op == tool || (op == "spawn" && tool == "run") || (tool == "cron" && strings.HasPrefix(op, "cron:")) {
			return true
		}
	}
	return false
}

func accessToolMiddleware(next server.ToolHandlerFunc) server.ToolHandlerFunc {
	return func(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		policy, err := loadAccessPolicy()
		if err != nil {
			return mcp.NewToolResultError(err.Error() + "; every Supervisor tool is refused until it is fixed"), nil
		}
		if policy != nil {
			caller := policy.resolve(callerFrom(ctx))
			if !policy.ruleFor(caller).allowsOp(request.Params.Name, request.GetArguments()) {
				name := request.Params.Name
				if name == "cron" {
					name = "cron:" + strings.ToLower(getStringArg(request.GetArguments(), "action", "list"))
				}
				return mcp.NewToolResultError(fmt.Sprintf("caller %s may not use %s (policy.json ops)", caller.label(), name)), nil
			}
		}
		return next(ctx, request)
	}
}

func accessToolFilter(ctx context.Context, tools []mcp.Tool) []mcp.Tool {
	policy, err := loadAccessPolicy()
	if err != nil {
		return []mcp.Tool{}
	}
	if policy == nil {
		return tools
	}
	rule := policy.ruleFor(policy.resolve(callerFrom(ctx)))
	out := make([]mcp.Tool, 0, len(tools))
	for _, tool := range tools {
		if rule.listsOp(tool.Name) {
			out = append(out, tool)
		}
	}
	return out
}

func newSupervisorMCPServer() *server.MCPServer {
	s := server.NewMCPServer("Supervisor", "1.0.0",
		server.WithToolHandlerMiddleware(accessToolMiddleware),
		server.WithToolFilter(accessToolFilter),
	)
	registerTools(s)
	return s
}

func acceptsCallerToken(r *http.Request) bool {
	return identifyCaller(r).Name != ""
}

func callerListed(list []string, caller callerIdentity) bool {
	for _, entry := range list {
		switch {
		case entry == anyCaller && caller.Name != "":
			return true
		case entry == anonymousCaller && caller.Name == "":
			return true
		case caller.Name != "" && entry == caller.Name:
			return true
		}
	}
	return false
}

func machinePolicyFor(id string) (*machinePolicy, error) {
	targets, err := loadRemoteMachines()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if target, ok := targets[id]; ok {
		return target.Policy, nil
	}
	return nil, nil
}

func machineAccessError(policy *accessPolicy, caller callerIdentity, machine string, mpol *machinePolicy) error {
	if mpol != nil && mpol.Callers != nil && !callerListed(mpol.Callers, caller) {
		return fmt.Errorf("caller %s may not launch on machine %s (its machines.json policy.callers does not list the caller)", caller.label(), machine)
	}
	if rule := policy.ruleFor(caller); rule != nil && rule.Machines != nil && !globMatchAny(rule.Machines, machine) {
		return fmt.Errorf("caller %s may not launch on machine %s (policy.json machines)", caller.label(), machine)
	}
	return nil
}

func checkMachineVisible(ctx context.Context, machine string) error {
	policy, err := loadAccessPolicy()
	if err != nil {
		return err
	}
	mpol, err := machinePolicyFor(machine)
	if err != nil {
		return err
	}
	return machineAccessError(policy, policy.resolve(callerFrom(ctx)), machine, mpol)
}

func globMatch(pattern, s string) bool {
	p, i := 0, 0
	star, mark := -1, 0
	for i < len(s) {
		switch {
		case p < len(pattern) && (pattern[p] == '?' || pattern[p] == s[i]):
			p++
			i++
		case p < len(pattern) && pattern[p] == '*':
			star, mark = p, i
			p++
		case star >= 0:
			p = star + 1
			mark++
			i = mark
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

func globMatchAny(patterns []string, s string) bool {
	for _, pattern := range patterns {
		if globMatch(pattern, s) {
			return true
		}
	}
	return false
}

func canonicalRoute(id string, routes []string) string {
	best := ""
	for _, prefix := range routes {
		if len(prefix) > len(best) && len(id) > len(prefix) && strings.HasPrefix(id, prefix) {
			best = prefix
		}
	}
	return id[len(best):]
}

func modelPatternMatch(pattern, model string, routes []string) bool {
	pattern = canonicalRoute(modelBase(pattern), routes)
	model = modelBase(model)
	if pattern == "" || model == "" || strings.HasPrefix(pattern, "@") {
		return false
	}
	candidates := []string{model, canonicalRoute(model, routes)}
	for i := range len(model) {
		if model[i] == '/' {
			candidates = append(candidates, model[i+1:])
		}
	}
	for _, candidate := range candidates {
		if globMatch(pattern, candidate) {
			return true
		}
	}
	if !strings.Contains(model, "/") {
		if i := strings.LastIndex(pattern, "/"); i >= 0 && !strings.ContainsAny(pattern[i+1:], "*?") && pattern[i+1:] == model {
			return true
		}
	}
	return false
}

func modelMatchAny(patterns []string, model string, routes []string) bool {
	for _, pattern := range patterns {
		if modelPatternMatch(pattern, model, routes) {
			return true
		}
	}
	return false
}

func roleMatchAny(patterns []string, selector string) bool {
	role := modelBase(selector)
	for _, pattern := range patterns {
		if strings.HasPrefix(pattern, "@") && globMatch(modelBase(pattern), role) {
			return true
		}
	}
	return false
}

func concretePatterns(patterns []string) []string {
	var out []string
	for _, pattern := range patterns {
		if !strings.HasPrefix(pattern, "@") {
			out = append(out, pattern)
		}
	}
	return out
}

type modelRule struct {
	Source   string   `json:"source"`
	Patterns []string `json:"patterns"`
	Routes   []string `json:"routes,omitempty"`
}

func (r modelRule) admits(model string) bool {
	return modelMatchAny(r.Patterns, model, r.Routes)
}

type callerModelPolicy struct {
	Mode      string              `json:"mode,omitempty"`
	Models    map[string][]string `json:"models,omitempty"`
	Routes    []string            `json:"routes,omitempty"`
	ChainOnly []string            `json:"chain_only,omitempty"`
	Scope     []string            `json:"scope,omitempty"`
}

const callerModelPolicyMaxEntries = 4096

func callerModelPolicyArg(args map[string]any) (*callerModelPolicy, error) {
	raw, ok := args["caller_model_policy"]
	if !ok || raw == nil {
		return nil, nil
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("caller_model_policy: %w", err)
	}
	var p callerModelPolicy
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("caller_model_policy: %w", err)
	}
	p.Mode = strings.ToLower(strings.TrimSpace(p.Mode))
	switch p.Mode {
	case "":
		p.Mode = "enforce"
	case "off", "report", "enforce":
	default:
		return nil, fmt.Errorf("caller_model_policy.mode must be off, report or enforce")
	}
	if len(p.Models)+len(p.Routes)+len(p.ChainOnly)+len(p.Scope) > callerModelPolicyMaxEntries {
		return nil, fmt.Errorf("caller_model_policy has more than %d entries", callerModelPolicyMaxEntries)
	}
	if len(p.Models) == 0 && len(p.Scope) == 0 {
		return nil, nil
	}
	return &p, nil
}

func (p *callerModelPolicy) active() bool {
	return p != nil && len(p.Models) > 0 && p.Mode != "off"
}

func (p *callerModelPolicy) entry(model string) (string, []string, bool) {
	ids := make([]string, 0, len(p.Models))
	for id := range p.Models {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if modelPatternMatch(id, model, p.Routes) {
			return id, p.Models[id], true
		}
	}
	return "", nil, false
}

func (p *callerModelPolicy) chainOnly(id string) bool {
	for _, entry := range p.ChainOnly {
		if canonicalRoute(entry, p.Routes) == canonicalRoute(id, p.Routes) {
			return true
		}
	}
	return false
}

func (p *callerModelPolicy) modelIDs() []string {
	ids := make([]string, 0, len(p.Models))
	for id := range p.Models {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

type launchCheck struct {
	Caller  callerIdentity
	Machine string

	Policy *machinePolicy

	Backend agentBackend

	Selector string
	Thinking string
	Fallback string
	Tools    []string

	OptionKeys []string

	CallerModels *callerModelPolicy

	Role func(selector string) (string, bool)
}

type launchGrant struct {
	Caller callerIdentity

	Tools []string

	ModelRules []modelRule

	Reports []string
}

func authorizeLaunch(check launchCheck) (launchGrant, error) {
	policy, err := loadAccessPolicy()
	if err != nil {
		return launchGrant{}, err
	}
	caller := policy.resolve(check.Caller)
	if caller.Removed {
		return launchGrant{Caller: caller}, fmt.Errorf("%s: its stored launches are refused until it is configured again", caller.Note)
	}
	grant := launchGrant{Caller: caller}
	if err := machineAccessError(policy, caller, check.Machine, check.Policy); err != nil {
		return grant, err
	}
	rule := policy.ruleFor(caller)
	if err := checkOptionKeys(caller, check.Machine, check.Policy, rule, check.OptionKeys); err != nil {
		return grant, err
	}
	if grant.Tools, err = grantTools(caller, check.Machine, check.Policy, rule, check.Tools); err != nil {
		return grant, err
	}
	omp := check.Backend == nil
	selector := strings.TrimSpace(check.Selector)
	var model string
	var known bool
	if omp {
		if selector == "" {
			selector = defaultModelSelector
		}
		if isModelRoleSelector(selector) {
			if check.Role != nil {
				model, known = check.Role(modelBase(selector))
			}
		} else {
			model, known = modelBase(selector), true
		}
	} else {
		model, known = backendPolicyModel(check.Backend, check.Policy, selector)
	}
	fallbacks := explicitFallbacks(check.Fallback)

	type ruleSet struct {
		source   string
		patterns []string
	}
	var sets []ruleSet
	if check.Policy != nil && check.Policy.Models != nil {
		sets = append(sets, ruleSet{"machines.json policy.models of " + check.Machine, check.Policy.Models})
	}
	if rule != nil && rule.Models != nil {
		if list, ok := rule.Models[check.Machine]; ok {
			sets = append(sets, ruleSet{fmt.Sprintf("policy.json models[%s] of caller %s", check.Machine, caller.label()), list})
		} else if list, ok := rule.Models[anyMachine]; ok {
			sets = append(sets, ruleSet{fmt.Sprintf("policy.json models[*] of caller %s", caller.label()), list})
		}
	}
	for _, set := range sets {
		concrete := concretePatterns(set.patterns)

		for _, entry := range fallbacks {
			if !modelMatchAny(concrete, entry, nil) {
				return grant, fmt.Errorf("fallback model %s is outside %s: %s", entry, set.source, strings.Join(set.patterns, ", "))
			}
		}
		if omp && isModelRoleSelector(selector) && roleMatchAny(set.patterns, selector) {
			if len(fallbacks) > 0 {
				grant.ModelRules = append(grant.ModelRules, modelRule{Source: set.source, Patterns: append(concrete, fallbacks...)})
			}

			continue
		}
		switch {
		case known:
			if !modelMatchAny(concrete, model, nil) {
				return grant, fmt.Errorf("model %s is outside %s: %s", describeLaunchModel(selector, model), set.source, strings.Join(set.patterns, ", "))
			}
		case omp && len(concrete) > 0:

		default:
			return grant, fmt.Errorf("model %s cannot be checked against %s: %s", describeUnknownModel(check, selector), set.source, strings.Join(set.patterns, ", "))
		}
		if omp {
			grant.ModelRules = append(grant.ModelRules, modelRule{Source: set.source, Patterns: concrete})
		}
	}

	if cmp := check.CallerModels; cmp != nil {
		if len(cmp.Scope) > 0 {
			const source = "the caller's enabledModels"
			switch {
			case known:
				if !modelMatchAny(cmp.Scope, model, cmp.Routes) {
					return grant, fmt.Errorf("model %s is outside %s: %s", describeLaunchModel(selector, model), source, strings.Join(cmp.Scope, ", "))
				}
			case !omp && len(sets) > 0:

				return grant, fmt.Errorf("model %s cannot be checked against %s", describeUnknownModel(check, selector), source)
			}
			for _, entry := range fallbacks {
				if !modelMatchAny(cmp.Scope, entry, cmp.Routes) {
					return grant, fmt.Errorf("fallback model %s is outside %s", entry, source)
				}
			}
			if omp {
				grant.ModelRules = append(grant.ModelRules, modelRule{Source: source, Patterns: append([]string(nil), cmp.Scope...), Routes: cmp.Routes})
			}
		}
		if cmp.active() {
			var reasons []string
			switch {
			case known:
				id, efforts, ok := cmp.entry(model)
				effort := requestedEffort(selector, check.Thinking)
				switch {
				case !ok:
					reasons = append(reasons, fmt.Sprintf("%s is not in modelPolicy.models", model))
				case cmp.chainOnly(id):
					reasons = append(reasons, fmt.Sprintf("%s is chain-only in modelPolicy (role values and fallbacks only, never a launch's pick)", id))
				case effort != "" && !containsString(efforts, effort):
					if len(efforts) == 0 {
						reasons = append(reasons, fmt.Sprintf("%s runs only at its default effort, not %s", id, effort))
					} else {
						reasons = append(reasons, fmt.Sprintf("effort %s is not allowed for %s (allowed: %s)", effort, id, strings.Join(efforts, "|")))
					}
				}
			case !omp && len(sets) > 0:
				reasons = append(reasons, fmt.Sprintf("%s cannot be checked against modelPolicy", describeUnknownModel(check, selector)))
			}
			for _, entry := range fallbacks {
				if _, _, ok := cmp.entry(entry); !ok {
					reasons = append(reasons, fmt.Sprintf("fallback %s is not in modelPolicy.models", entry))
				}
			}
			if len(reasons) > 0 {
				text := strings.Join(reasons, "; ")
				if cmp.Mode == "report" {
					grant.Reports = append(grant.Reports, "caller report: "+describeLaunchModel(selector, model)+": "+text)
				} else {
					return grant, fmt.Errorf("model %s refused by the caller's modelPolicy: %s", describeLaunchModel(selector, model), text)
				}
			}
			if omp && cmp.Mode == "enforce" {
				grant.ModelRules = append(grant.ModelRules, modelRule{Source: "the caller's modelPolicy", Patterns: cmp.modelIDs(), Routes: cmp.Routes})
			}
		}
	}
	return grant, nil
}

func requestedEffort(selector, thinking string) string {
	_, level := splitLevel(selector)
	effort := strings.ToLower(strings.TrimSpace(level))
	if effort == "" {
		effort = strings.ToLower(strings.TrimSpace(thinking))
	}
	if effort == "auto" || effort == "inherit" {
		return ""
	}
	return effort
}

func describeLaunchModel(selector, model string) string {
	if model == "" || modelBase(selector) == model {
		return selector
	}
	return selector + " (" + model + ")"
}

func describeUnknownModel(check launchCheck, selector string) string {
	if check.Backend != nil {
		if selector == "" {
			selector = "default"
		}
		return fmt.Sprintf("%q on %s (a %s backend picks it; map it in machines.json policy.model_ids)", selector, check.Machine, check.Backend.Kind())
	}
	return selector
}

func explicitFallbacks(fallback string) []string {
	fallback = strings.TrimSpace(fallback)
	if fallback == "" || fallback == fallbackNone || fallback == fallbackChain {
		return nil
	}
	return strings.FieldsFunc(fallback, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == '\t' })
}

type backendModelResolver interface {
	policyModel(vendor string) string
}

func backendPolicyModel(b agentBackend, mpol *machinePolicy, selector string) (string, bool) {
	vendor := strings.TrimSpace(selector)
	if vendor == "" {
		vendor = "default"
	}
	if mpol != nil {
		if id := strings.TrimSpace(mpol.ModelIDs[vendor]); id != "" {
			return id, true
		}
	}
	if r, ok := b.(backendModelResolver); ok {
		if id := r.policyModel(vendor); id != "" {
			return id, true
		}
	}
	if vendor == "default" {
		return "", false
	}
	return vendor, true
}

func grantTools(caller callerIdentity, machine string, mpol *machinePolicy, rule *callerRule, requested []string) ([]string, error) {
	var caps [][]string
	var sources []string
	if mpol != nil && mpol.Tools != nil {
		caps = append(caps, mpol.Tools)
		sources = append(sources, "machines.json policy.tools of "+machine)
	}
	if rule != nil && rule.Tools != nil {
		caps = append(caps, rule.Tools)
		sources = append(sources, "policy.json tools of caller "+caller.label())
	}
	if len(caps) == 0 {
		return requested, nil
	}
	var allowed []string
	for _, tool := range caps[0] {
		inAll := !containsString(allowed, tool)
		for _, other := range caps[1:] {
			inAll = inAll && containsString(other, tool)
		}
		if inAll {
			allowed = append(allowed, tool)
		}
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("no tool is allowed by every cap (%s)", strings.Join(sources, "; "))
	}
	if len(requested) == 0 {
		return allowed, nil
	}
	for _, tool := range requested {
		if !containsString(allowed, tool) {
			return nil, fmt.Errorf("tool %s is outside the job tool cap (%s): %s", tool, strings.Join(sources, "; "), strings.Join(allowed, ", "))
		}
	}
	return requested, nil
}

type backendToolRestrictor interface {
	restrictTools(tools []string, options map[string]any) (map[string]any, error)
}

func authorizeOmpLaunch(spec jobSpec, remote *remoteMachine, rawModel string) (launchGrant, error) {
	var mpol *machinePolicy
	if remote != nil {
		mpol = remote.Policy
	} else {
		var err error
		if mpol, err = machinePolicyFor(spec.Machine); err != nil {
			return launchGrant{}, err
		}
	}
	return authorizeLaunch(launchCheck{
		Caller: spec.Caller, Machine: spec.Machine, Policy: mpol,
		Selector: rawModel, Thinking: spec.Thinking, Fallback: spec.Fallback,
		Tools: spec.Tools, CallerModels: spec.CallerModels,
		Role: func(role string) (string, bool) {
			policy := policyForMachine(spec.Machine, remote)
			if policy == nil {
				return "", false
			}
			found, _, ok := policy.findRole(role)
			if !ok || found.Model == "" {
				return "", false
			}
			return found.Model, true
		},
	})
}

func preflightLaunch(spec jobSpec) error {
	machine := strings.TrimSpace(spec.Machine)
	if machine == "" {
		var err error
		if machine, err = defaultLaunchMachine(); err != nil {
			return err
		}
	}
	b, alias, err := resolveBackend(machine)
	if err != nil {
		return err
	}
	check := launchCheck{
		Caller: spec.Caller, Selector: spec.RawModel, Thinking: spec.Thinking, Fallback: spec.Fallback,
		Tools: spec.Tools, CallerModels: spec.CallerModels,
	}
	if b != nil {
		check.Machine, check.Backend = alias, b
	} else {
		remote, err := resolveRemoteMachine(machine)
		if err != nil {
			return err
		}
		check.Machine = machine
		if remote == nil {
			check.Machine = localMachineName()
		}
	}
	if check.Policy, err = machinePolicyFor(check.Machine); err != nil {
		return err
	}
	_, err = authorizeLaunch(check)
	return err
}

func checkOptionKeys(caller callerIdentity, machine string, mpol *machinePolicy, rule *callerRule, keys []string) error {
	for _, key := range keys {
		if mpol != nil && mpol.Options != nil && !containsString(mpol.Options, key) {
			return fmt.Errorf("spawn option %s is not allowed on machine %s (machines.json policy.options: %s)", key, machine, strings.Join(mpol.Options, ", "))
		}
		if rule != nil && rule.Options != nil && !containsString(rule.Options, key) {
			return fmt.Errorf("spawn option %s is not allowed for caller %s (policy.json options: %s)", key, caller.label(), strings.Join(rule.Options, ", "))
		}
	}
	return nil
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
