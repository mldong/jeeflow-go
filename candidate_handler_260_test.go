package jeeflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/mldong/jeeflow-go/engine"
	"github.com/mldong/jeeflow-go/facade"
	"github.com/mldong/jeeflow-go/memory"
	"github.com/mldong/jeeflow-go/metadata"
	"github.com/mldong/jeeflow-go/model"
	"github.com/mldong/jeeflow-go/spi"
)

// issues/260：六枚内置候选人处理类、上下文兼容、元数据/运行时一致与 candidatePage 空结果语义。

type candidate260OrgProvider struct {
	roles        map[string][]string
	leaders      map[string][]string
	mainLeaders  map[string][]string
	roleErrors   map[string]error
	leaderErrors map[string]error
	mainErrors   map[string]error
	calls        []string
}

func newCandidate260OrgProvider() *candidate260OrgProvider {
	return &candidate260OrgProvider{
		roles: map[string][]string{
			"R1": {"role1", "shared"},
			"R2": {"shared", "role2"},
			"0":  {"zeroRole"},
		},
		leaders: map[string][]string{
			"D1": {"leader1", "shared"},
			"D2": {"shared", "leader2"},
			"0":  {"zeroLeader"},
		},
		mainLeaders: map[string][]string{
			"D1": {"boss1", "shared"},
			"D2": {"shared", "boss2"},
			"0":  {"zeroMain"},
		},
		roleErrors:   map[string]error{"BAD": errors.New("bad role")},
		leaderErrors: map[string]error{"BAD": errors.New("bad dept")},
		mainErrors:   map[string]error{"BAD": errors.New("bad dept")},
	}
}

func (p *candidate260OrgProvider) FindByRole(code string) ([]string, error) {
	p.calls = append(p.calls, "role:"+code)
	if err := p.roleErrors[code]; err != nil {
		return nil, err
	}
	return p.roles[code], nil
}

func (p *candidate260OrgProvider) FindDeptLeaders(id string) ([]string, error) {
	p.calls = append(p.calls, "leader:"+id)
	if err := p.leaderErrors[id]; err != nil {
		return nil, err
	}
	return p.leaders[id], nil
}

func (p *candidate260OrgProvider) FindDeptMainLeaders(id string) ([]string, error) {
	p.calls = append(p.calls, "main:"+id)
	if err := p.mainErrors[id]; err != nil {
		return nil, err
	}
	return p.mainLeaders[id], nil
}

type candidate260PostProvider struct {
	members map[string][]string
	errors  map[string]error
	calls   []string
}

func newCandidate260PostProvider() *candidate260PostProvider {
	return &candidate260PostProvider{
		members: map[string][]string{
			"P1": {"post1", "shared"},
			"P2": {"shared", "post2"},
			"0":  {"zeroPost"},
		},
		errors: map[string]error{"BAD": errors.New("bad post")},
	}
}

func (p *candidate260PostProvider) FindByPost(code string) ([]string, error) {
	p.calls = append(p.calls, code)
	if err := p.errors[code]; err != nil {
		return nil, err
	}
	return p.members[code], nil
}

func candidate260Registry(org spi.OrgUserProvider, post spi.PostUserProvider) *engine.HandlerRegistry {
	reg := engine.NewHandlerRegistry()
	if post == nil {
		engine.RegisterBuiltinCandidates(reg, org)
	} else {
		engine.RegisterBuiltinCandidates(reg, org, post)
	}
	return reg
}

func candidate260Node(props map[string]interface{}) *model.FlowNode {
	return &model.FlowNode{ID: "review", Properties: props}
}

func candidate260Execution(reg *engine.HandlerRegistry, args map[string]interface{}) *engine.CandidateExecutionContext {
	return &engine.CandidateExecutionContext{
		Node:            candidate260Node(nil),
		ProcessInstance: &model.ProcessInstance{Operator: "applicant1"},
		Operator:        "operator1",
		Args:            args,
		Registry:        reg,
	}
}

func candidate260Handle(t *testing.T, reg *engine.HandlerRegistry, name string, node *model.FlowNode,
	execution *engine.CandidateExecutionContext) []string {
	t.Helper()
	handler := reg.ResolveCandidate(name)
	if handler == nil {
		t.Fatalf("候选处理器未注册: %s", name)
	}
	return handler.HandleWithContext(node, execution)
}

func candidate260Eq(t *testing.T, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("实得 %q，want %q", got, want)
	}
}

func TestCandidate260GlobalUnionAndFailures(t *testing.T) {
	org := newCandidate260OrgProvider()
	reg := candidate260Registry(org, nil)
	node := candidate260Node(map[string]interface{}{
		"candidateUsers":  " user1, ,user2,user1,0 ",
		"candidateGroups": []interface{}{"R1", "R2", "BAD", nil, "R1"},
	})
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerGlobalCandidate, node, nil),
		[]string{"user1", "user2", "0", "role1", "shared", "role2"})
	candidate260Eq(t, org.calls, []string{"role:R1", "role:R2", "role:BAD"})

	// Provider 缺失时用户来源仍有效；空节点/空值折空。
	reg = candidate260Registry(nil, nil)
	node = candidate260Node(map[string]interface{}{"candidateUsers": "user1", "candidateGroups": "R1"})
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerGlobalCandidate, node, nil), []string{"user1"})
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerGlobalCandidate, candidate260Node(nil), nil), nil)
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerGlobalCandidate, nil, nil), nil)
}

func TestCandidate260PostInputsAndFailures(t *testing.T) {
	cases := []struct {
		name  string
		value interface{}
		want  []string
		calls []string
	}{
		{"逗号串保序去重", " P1, ,P2,P1,BAD ", []string{"post1", "shared", "post2"}, []string{"P1", "P2", "BAD"}},
		{"字符串切片", []string{"P1", "P2"}, []string{"post1", "shared", "post2"}, []string{"P1", "P2"}},
		{"接口切片与数字0", []interface{}{nil, "P1", int64(0), "0"}, []string{"post1", "shared", "zeroPost"}, []string{"P1", "0"}},
		{"数组", [1]string{"P2"}, []string{"shared", "post2"}, []string{"P2"}},
		{"数组元素不二次拆", []string{"P1,P2"}, nil, []string{"P1,P2"}},
		{"接口元素不二次拆", []interface{}{"P1,P2", "P2"}, []string{"shared", "post2"}, []string{"P1,P2", "P2"}},
		{"数字0合法", int64(0), []string{"zeroPost"}, []string{"0"}},
		{"字符串0合法", "0", []string{"zeroPost"}, []string{"0"}},
		{"nil", nil, nil, nil},
		{"空串", "  ", nil, nil},
		{"空切片", []string{}, nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			post := newCandidate260PostProvider()
			reg := candidate260Registry(nil, post)
			node := candidate260Node(map[string]interface{}{"candidatePosts": c.value})
			candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerPostCandidate, node, nil), c.want)
			candidate260Eq(t, post.calls, c.calls)
		})
	}

	reg := candidate260Registry(nil, nil)
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerPostCandidate,
		candidate260Node(map[string]interface{}{"candidatePosts": "P1"}), nil), nil)
}

func TestCandidate260DepartmentLeaderTiers(t *testing.T) {
	cases := []struct {
		name    string
		handler string
		value   interface{}
		want    []string
		calls   []string
	}{
		{engine.HandlerDeptLeaderCandidate, engine.HandlerDeptLeaderCandidate, " D1, ,D2,D1,BAD ", []string{"leader1", "shared", "leader2"}, []string{"leader:D1", "leader:D2", "leader:BAD"}},
		{engine.HandlerDeptMainLeaderCandidate, engine.HandlerDeptMainLeaderCandidate, "D1,D2,BAD", []string{"boss1", "shared", "boss2"}, []string{"main:D1", "main:D2", "main:BAD"}},
		{engine.HandlerDeptLeaderCandidate, engine.HandlerDeptLeaderCandidate, []interface{}{nil, "D1", int64(0), "0"}, []string{"leader1", "shared", "zeroLeader"}, []string{"leader:D1", "leader:0"}},
		{engine.HandlerDeptMainLeaderCandidate, engine.HandlerDeptMainLeaderCandidate, []string{"D1,D2"}, nil, []string{"main:D1,D2"}},
		{engine.HandlerDeptLeaderCandidate, engine.HandlerDeptLeaderCandidate, int64(0), []string{"zeroLeader"}, []string{"leader:0"}},
		{engine.HandlerDeptMainLeaderCandidate, engine.HandlerDeptMainLeaderCandidate, nil, nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			org := newCandidate260OrgProvider()
			reg := candidate260Registry(org, nil)
			node := candidate260Node(map[string]interface{}{"candidateDeptIds": c.value})
			candidate260Eq(t, candidate260Handle(t, reg, c.handler, node, nil), c.want)
			candidate260Eq(t, org.calls, c.calls)
		})
	}
	for _, name := range []string{engine.HandlerDeptLeaderCandidate, engine.HandlerDeptMainLeaderCandidate} {
		reg := candidate260Registry(nil, nil)
		candidate260Eq(t, candidate260Handle(t, reg, name,
			candidate260Node(map[string]interface{}{"candidateDeptIds": "D1"}), nil), nil)
	}
}

func TestCandidate260FormFieldFourTiersAndValueShapes(t *testing.T) {
	cases := []struct {
		name   string
		nodeID string
		args   map[string]interface{}
		want   []string
	}{
		{"f_节点名优先", "review", map[string]interface{}{"f_review": "u1,u2", "review": "wrong"}, []string{"u1", "u2"}},
		{"裸节点名回落", "review", map[string]interface{}{"review": "u2"}, []string{"u2"}},
		{"#右半裸名优先", "manager#approver", map[string]interface{}{"approver": "u3", "f_approver": "wrong"}, []string{"u3"}},
		{"#右半f_回落", "manager#approver", map[string]interface{}{"f_approver": "u4"}, []string{"u4"}},
		{"取最后一个#右半", "a#b#approver", map[string]interface{}{"approver": "u5"}, []string{"u5"}},
		{"编号后缀f_优先", "review_01", map[string]interface{}{"f_review": "u6", "review": "wrong"}, []string{"u6"}},
		{"编号后缀裸名回落", "review_01", map[string]interface{}{"review": "u7"}, []string{"u7"}},
		{"编号后缀惰性base", "a_b_01", map[string]interface{}{"f_a_b": "u8", "a_b": "wrong", "a": "wrong2"}, []string{"u8"}},
		{"键存在null命中不回退", "review", map[string]interface{}{"f_review": nil, "review": "wrong"}, nil},
		{"缺失键", "review", map[string]interface{}{"other": "u9"}, nil},
		{"尾部空#不匹配", "manager#", map[string]interface{}{"": "u9", "f_": "wrong"}, nil},
		{"空base不匹配", "_01", map[string]interface{}{"f_": "u9"}, nil},
		{"数组元素不二次拆", "review", map[string]interface{}{"f_review": []string{"u1,u2", "u3"}}, []string{"u1,u2", "u3"}},
		{"接口数组不二次拆", "review", map[string]interface{}{"f_review": []interface{}{"u1,u2", "u3"}}, []string{"u1,u2", "u3"}},
		{"接口数组typed nil丢弃", "review", map[string]interface{}{"f_review": []interface{}{(*string)(nil), "u3"}}, []string{"u3"}},
		{"trim去重且0合法", "review", map[string]interface{}{"f_review": []interface{}{" 0 ", "u1", "u1", "", nil}}, []string{"0", "u1"}},
	}
	reg := candidate260Registry(nil, nil)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			node := &model.FlowNode{ID: c.nodeID}
			execution := candidate260Execution(reg, c.args)
			candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerFormFieldCandidate, node, execution), c.want)
		})
	}
	// 旧形状无上下文时折空，不 panic。
	candidate260Eq(t, reg.ResolveCandidate(engine.HandlerFormFieldCandidate).HandleWithContext(nil, nil), nil)
}

type candidate260OperatorAssignment struct{}

func (candidate260OperatorAssignment) Assign(_ *model.FlowNode, _ *model.ProcessInstance, operator string) []string {
	return []string{operator, "0", operator}
}

func TestCandidate260SameAsAssigneeUsesDefaultResolutionOnly(t *testing.T) {
	reg := candidate260Registry(nil, nil)
	reg.RegisterAssignment("candidate260Operator", candidate260OperatorAssignment{})

	cases := []struct {
		name  string
		props map[string]interface{}
		args  map[string]interface{}
		want  []string
	}{
		{"固定assignee与applicant", map[string]interface{}{"assignee": "applicant,leader"}, map[string]interface{}{engine.KeyNextNodeOperator: "wrong"}, []string{"applicant1", "leader"}},
		{"变量assignee", map[string]interface{}{"assignee": "picked"}, map[string]interface{}{"picked": []interface{}{" u1 ", "u2", "u1"}, engine.KeyNextNodeOperator: "wrong"}, []string{"u1", "u2"}},
		{"assignmentHandler", map[string]interface{}{"assignmentHandler": "candidate260Operator"}, map[string]interface{}{engine.KeyNextNodeOperator: "wrong"}, []string{"operator1", "0"}},
		{"assignee压过handler", map[string]interface{}{"assignee": "fixed", "assignmentHandler": "candidate260Operator"}, nil, []string{"fixed"}},
		{"空assignee回落handler", map[string]interface{}{"assignee": " , , ", "assignmentHandler": "candidate260Operator"}, nil, []string{"operator1", "0"}},
		{"无默认来源即使有tf也折空", map[string]interface{}{}, map[string]interface{}{engine.KeyNextNodeOperator: "wrong"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			execution := candidate260Execution(reg, c.args)
			candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerSameAsAssigneeCandidate,
				candidate260Node(c.props), execution), c.want)
		})
	}

	// 旧 Extensions.AssignmentHandler 也走同一个默认解析函数。
	execution := candidate260Execution(nil, nil)
	execution.LegacyAssignment = func(_ string, _ *model.FlowNode, _ *model.ProcessInstance) []string {
		return []string{"legacy", "legacy"}
	}
	candidate260Eq(t, candidate260Handle(t, reg, engine.HandlerSameAsAssigneeCandidate,
		candidate260Node(map[string]interface{}{"assignmentHandler": "legacyName"}), execution), []string{"legacy"})
	candidate260Eq(t, reg.ResolveCandidate(engine.HandlerSameAsAssigneeCandidate).HandleWithContext(nil, execution), nil)
	candidate260Eq(t, reg.ResolveCandidate(engine.HandlerSameAsAssigneeCandidate).HandleWithContext(candidate260Node(nil), nil), nil)
}

type candidate260Legacy struct{ calls int }

func (h *candidate260Legacy) Handle(_ *model.FlowNode) []string {
	h.calls++
	return []string{" legacy ", "legacy", "0"}
}

type candidate260Contextual struct {
	got *engine.CandidateExecutionContext
}

func (h *candidate260Contextual) HandleWithContext(_ *model.FlowNode, execution *engine.CandidateExecutionContext) []string {
	h.got = execution
	return []string{"contextual"}
}

func TestCandidate260ContextOverloadKeepsLegacyAndUnionOrder(t *testing.T) {
	reg := engine.NewHandlerRegistry()
	legacy := &candidate260Legacy{}
	contextual := &candidate260Contextual{}
	reg.RegisterGlobalCandidate(legacy)
	reg.RegisterCandidate("legacy", legacy)
	reg.RegisterCandidate("contextual", contextual)

	org := newCandidate260OrgProvider()
	node := candidate260Node(map[string]interface{}{
		"candidateHandler": "contextual",
		"candidateUsers":   "user1",
		"candidateGroups":  "R1",
	})
	execution := candidate260Execution(reg, nil)
	got := reg.ResolveCandidates(node, execution, engine.NewGlobalCandidateHandler(org))
	candidate260Eq(t, got, []string{"legacy", "0", "contextual", "user1", "role1", "shared"})
	if legacy.calls != 1 || contextual.got != execution {
		t.Fatalf("旧实现应被全局调用一次，上下文应原样透传: legacy=%d contextual=%p", legacy.calls, contextual.got)
	}
	// 节点注册入口同样接受旧实现，无需改动其方法签名。
	candidate260Eq(t, reg.ResolveCandidate("legacy").HandleWithContext(node, execution), []string{" legacy ", "legacy", "0"})
	if legacy.calls != 2 {
		t.Fatalf("旧节点实现应再调用一次，实得 %d", legacy.calls)
	}
}

func TestCandidate260SourceDetection(t *testing.T) {
	cases := []struct {
		name string
		node *model.FlowNode
		want bool
	}{
		{"nil", nil, false},
		{"未配置", candidate260Node(map[string]interface{}{"assignee": "leader"}), false},
		{"全空白", candidate260Node(map[string]interface{}{"candidateUsers": " ", "candidateGroups": "", "candidatePosts": nil, "candidateDeptIds": []string{}}), false},
		{"用户", candidate260Node(map[string]interface{}{"candidateUsers": "u1"}), true},
		{"角色", candidate260Node(map[string]interface{}{"candidateGroups": "R1"}), true},
		{"岗位数字0", candidate260Node(map[string]interface{}{"candidatePosts": int64(0)}), true},
		{"部门数组", candidate260Node(map[string]interface{}{"candidateDeptIds": []string{"D1"}}), true},
		{"处理类", candidate260Node(map[string]interface{}{"candidateHandler": engine.HandlerPostCandidate}), true},
		{"field旧位置", candidate260Node(map[string]interface{}{"field": map[string]interface{}{"candidateUsers": "u1"}}), true},
		{"顶层空白field回落", candidate260Node(map[string]interface{}{"candidateUsers": " ", "field": map[string]interface{}{"candidateUsers": "u1"}}), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := engine.HasCandidateSource(c.node); got != c.want {
				t.Fatalf("HasCandidateSource = %v, want %v", got, c.want)
			}
		})
	}
}

func TestCandidate260MetadataMatchesRuntime(t *testing.T) {
	want := []metadata.HandlerMeta{
		{Type: "CandidateHandler", ClassName: engine.HandlerGlobalCandidate, DisplayName: "指定用户和角色候选人", Order: -9999},
		{Type: "CandidateHandler", ClassName: engine.HandlerPostCandidate, DisplayName: "指定岗位候选人", Order: 120},
		{Type: "CandidateHandler", ClassName: engine.HandlerDeptLeaderCandidate, DisplayName: "指定部门负责人候选人", Order: 130},
		{Type: "CandidateHandler", ClassName: engine.HandlerDeptMainLeaderCandidate, DisplayName: "指定部门分管领导候选人", Order: 140},
		{Type: "CandidateHandler", ClassName: engine.HandlerSameAsAssigneeCandidate, DisplayName: "与下一节点办理人一致候选人", Order: 150},
		{Type: "CandidateHandler", ClassName: engine.HandlerFormFieldCandidate, DisplayName: "表单字段候选人", Order: 160},
	}
	metas := metadata.NewHandlerRegistry().ListHandlers("CandidateHandler")
	if !reflect.DeepEqual(metas, want) {
		t.Fatalf("候选元数据 = %+v, want %+v", metas, want)
	}

	org := newCandidate260OrgProvider()
	post := newCandidate260PostProvider()
	reg := engine.NewHandlerRegistry()
	engine.RegisterBuiltinAssignments(reg, &testUserProv{}, org, post)
	execution := candidate260Execution(reg, map[string]interface{}{"f_review": "formUser", engine.KeyNextNodeOperator: "wrong"})
	expected := map[string][]string{
		engine.HandlerGlobalCandidate:         {"user1", "role1", "shared"},
		engine.HandlerPostCandidate:           {"post1", "shared"},
		engine.HandlerDeptLeaderCandidate:     {"leader1", "shared"},
		engine.HandlerDeptMainLeaderCandidate: {"boss1", "shared"},
		engine.HandlerSameAsAssigneeCandidate: {"fixed"},
		engine.HandlerFormFieldCandidate:      {"formUser"},
	}
	for _, meta := range metas {
		handler := reg.ResolveCandidate(meta.ClassName)
		if handler == nil {
			t.Fatalf("元数据有、运行时无: %s", meta.ClassName)
		}
		node := candidate260Node(map[string]interface{}{
			"candidateHandler": meta.ClassName,
			"candidateUsers":   "user1",
			"candidateGroups":  "R1",
			"candidatePosts":   "P1",
			"candidateDeptIds": "D1",
			"assignee":         "fixed",
		})
		candidate260Eq(t, handler.HandleWithContext(node, execution), expected[meta.ClassName])
	}
}

// ─── candidatePage 集成 ──────────────────────────────────────────────────────

type candidate260PageHarness struct {
	facade   *facade.Facade
	repo     *memory.Repository
	eng      *engine.EngineImpl
	taskID   int64
	searches int
}

func candidate260LinearFlow(t *testing.T, props map[string]interface{}) string {
	t.Helper()
	raw, err := json.Marshal(props)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"name":"candidate260","displayName":"260候选","type":"approval","nodes":[
{"id":"start","type":"snaker:start","properties":{}},
{"id":"apply","type":"snaker:task","properties":{"assignee":"applicant","performType":0}},
{"id":"review","type":"snaker:task","properties":%s},
{"id":"end","type":"snaker:end","properties":{}}],
"edges":[{"id":"e0","sourceNodeId":"start","targetNodeId":"apply","properties":{}},
{"id":"e1","sourceNodeId":"apply","targetNodeId":"review","properties":{}},
{"id":"e2","sourceNodeId":"review","targetNodeId":"end","properties":{}}]}`, raw)
}

func newCandidate260PageHarness(t *testing.T, content string, vars map[string]interface{},
	customize func(*engine.HandlerRegistry)) *candidate260PageHarness {
	t.Helper()
	repo := memory.New()
	org := newCandidate260OrgProvider()
	post := newCandidate260PostProvider()
	reg := engine.NewHandlerRegistry()
	engine.RegisterBuiltinAssignments(reg, &testUserProv{}, org, post)
	if customize != nil {
		customize(reg)
	}
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetRegistry(reg)
	h := &candidate260PageHarness{repo: repo, eng: eng}
	h.facade = facade.New(eng, repo, memory.NewExt()).SetOrgUserProvider(org).SetUserSearch(
		func(map[string]interface{}) ([]map[string]interface{}, int, error) {
			h.searches++
			return []map[string]interface{}{{"id": "all-user", "realName": "全部用户"}}, 1, nil
		})
	def := registerFlowContent(repo, "candidate260", content)
	inst, err := eng.StartProcessInstanceByID(context.Background(), def.ID, "user1", vars)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	doing, err := repo.FindDoingTasks(context.Background(), inst.ID, nil)
	if err != nil || len(doing) == 0 {
		t.Fatalf("want doing tasks, got %v, err=%v", doing, err)
	}
	h.taskID = doing[0].ID
	return h
}

func (h *candidate260PageHarness) useTask(t *testing.T, name string) {
	t.Helper()
	inst, err := h.repo.FindInstanceByID(context.Background(), h.repoInstanceID(t))
	if err != nil {
		t.Fatal(err)
	}
	doing, err := h.repo.FindDoingTasks(context.Background(), inst.ID, []string{name})
	if err != nil || len(doing) != 1 {
		t.Fatalf("want doing task %s, got %v, err=%v", name, doing, err)
	}
	h.taskID = doing[0].ID
}

func (h *candidate260PageHarness) repoInstanceID(t *testing.T) int64 {
	t.Helper()
	task, err := h.repo.FindTaskByID(context.Background(), h.taskID)
	if err != nil || task == nil {
		t.Fatalf("task not found: %v", err)
	}
	return task.ProcessInstanceID
}

func (h *candidate260PageHarness) page(t *testing.T, extra map[string]interface{}) ([]string, int) {
	t.Helper()
	args := map[string]interface{}{"processTaskId": h.taskID, "pageNum": 1, "pageSize": 10}
	for k, v := range extra {
		args[k] = v
	}
	r := h.facade.Flow("processTask/candidatePage", args)
	if code, _ := r["code"].(int); code != 0 {
		t.Fatalf("candidatePage failed: %v", r)
	}
	data, _ := r["data"].(map[string]interface{})
	count, _ := data["recordCount"].(int)
	var ids []string
	switch rows := data["rows"].(type) {
	case []interface{}:
		for _, row := range rows {
			m, _ := row.(map[string]interface{})
			ids = append(ids, fmt.Sprint(m["id"]))
		}
	case []map[string]interface{}:
		for _, m := range rows {
			ids = append(ids, fmt.Sprint(m["id"]))
		}
	default:
		t.Fatalf("rows 形状异常: %T", data["rows"])
	}
	return ids, count
}

func TestCandidate260CandidatePagePreservesNumericIDs(t *testing.T) {
	const deptID = "9100000000000000101"
	content := candidate260LinearFlow(t, map[string]interface{}{
		"candidateHandler": engine.HandlerGlobalCandidate,
		"candidateUsers":   []interface{}{json.Number(deptID), json.Number("9100000000000000002")},
	})
	h := newCandidate260PageHarness(t, content, nil, nil)
	ids, count := h.page(t, nil)
	candidate260Eq(t, ids, []string{deptID, "9100000000000000002"})
	if count != 2 {
		t.Fatalf("recordCount=%d, want 2", count)
	}
}

func TestCandidate260CandidatePageSourcesAndFallback(t *testing.T) {
	cases := []struct {
		name      string
		props     map[string]interface{}
		vars      map[string]interface{}
		request   map[string]interface{}
		customize func(*engine.HandlerRegistry)
		want      []string
		searches  int
	}{
		{
			name: "未配置回退用户搜索", props: map[string]interface{}{"assignee": "leader"},
			want: []string{"all-user"}, searches: 1,
		},
		{
			name: "配置用户角色但解析为空不回退", props: map[string]interface{}{"candidateUsers": "", "candidateGroups": "missing"},
		},
		{
			name: "静态用户角色并集", props: map[string]interface{}{"candidateUsers": "user1,user1,0", "candidateGroups": "R1"},
			want: []string{"user1", "0", "role1", "shared"},
		},
		{
			name: "岗位处理类多来源并集", props: map[string]interface{}{
				"candidateHandler": engine.HandlerPostCandidate,
				"candidatePosts":   []interface{}{"P1", "P2", "BAD"},
				"candidateUsers":   "user1",
			},
			want: []string{"post1", "shared", "post2", "user1"},
		},
		{
			name: "部门负责人处理类", props: map[string]interface{}{
				"candidateHandler": engine.HandlerDeptLeaderCandidate,
				"candidateDeptIds": "D1,BAD,D2",
			},
			want: []string{"leader1", "shared", "leader2"},
		},
		{
			name: "部门分管领导处理类", props: map[string]interface{}{
				"candidateHandler": engine.HandlerDeptMainLeaderCandidate,
				"candidateDeptIds": "D1,D2",
			},
			want: []string{"boss1", "shared", "boss2"},
		},
		{
			name: "岗位来源未选处理类不得自行解析", props: map[string]interface{}{"candidatePosts": "P1"},
		},
		{
			name: "部门来源未选处理类不得自行解析", props: map[string]interface{}{"candidateDeptIds": "D1"},
		},
		{
			name: "单来源失败不影响静态用户", props: map[string]interface{}{
				"candidateHandler": engine.HandlerPostCandidate,
				"candidatePosts":   "BAD",
				"candidateUsers":   "user1",
			},
			want: []string{"user1"},
		},
		{
			name: "所有来源失败空页", props: map[string]interface{}{
				"candidateHandler": engine.HandlerPostCandidate,
				"candidatePosts":   "BAD",
			},
		},
		{
			name: "SameAsAssignee固定办理人忽略tf", props: map[string]interface{}{
				"candidateHandler": engine.HandlerSameAsAssigneeCandidate,
				"assignee":         "applicant,leader",
			},
			request: map[string]interface{}{engine.KeyNextNodeOperator: "wrong"},
			want:    []string{"user1", "leader"},
		},
		{
			name: "SameAsAssignee复用assignmentHandler与请求操作人", props: map[string]interface{}{
				"candidateHandler":  engine.HandlerSameAsAssigneeCandidate,
				"assignmentHandler": "candidate260Operator",
			},
			request: map[string]interface{}{"operator": "currentUser", engine.KeyNextNodeOperator: "wrong"},
			customize: func(reg *engine.HandlerRegistry) {
				reg.RegisterAssignment("candidate260Operator", candidate260OperatorAssignment{})
			},
			want: []string{"currentUser", "0"},
		},
		{
			name: "SameAsAssignee无默认来源空页", props: map[string]interface{}{
				"candidateHandler": engine.HandlerSameAsAssigneeCandidate,
			},
			request: map[string]interface{}{engine.KeyNextNodeOperator: "wrong"},
		},
		{
			name: "FormField请求参数覆盖实例变量", props: map[string]interface{}{
				"candidateHandler": engine.HandlerFormFieldCandidate,
			},
			vars:    map[string]interface{}{"f_review": "instanceUser"},
			request: map[string]interface{}{"f_review": "requestUser"},
			want:    []string{"requestUser"},
		},
		{
			name: "FormField键存在null命中空页", props: map[string]interface{}{
				"candidateHandler": engine.HandlerFormFieldCandidate,
			},
			vars:    map[string]interface{}{"f_review": "instanceUser"},
			request: map[string]interface{}{"f_review": nil},
		},
		{
			name: "未知候选处理类配置后空页", props: map[string]interface{}{"candidateHandler": "com.example.MissingCandidate"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newCandidate260PageHarness(t, candidate260LinearFlow(t, c.props), c.vars, c.customize)
			got, count := h.page(t, c.request)
			candidate260Eq(t, got, c.want)
			if count != len(c.want) {
				t.Fatalf("recordCount = %d, want %d", count, len(c.want))
			}
			if h.searches != c.searches {
				t.Fatalf("userSearch 调用 = %d, want %d", h.searches, c.searches)
			}
		})
	}
}

func TestCandidate260CandidatePageTraversesForkJoinAndDecision(t *testing.T) {
	forkJoin := `{"name":"candidate260-fork","nodes":[
{"id":"start","type":"snaker:start","properties":{}},
{"id":"apply","type":"snaker:task","properties":{"assignee":"applicant"}},
{"id":"fork","type":"snaker:fork","properties":{}},
{"id":"taskA","type":"snaker:task","properties":{"candidateUsers":"userA"}},
{"id":"taskB","type":"snaker:task","properties":{"candidateUsers":"userB"}},
{"id":"join","type":"snaker:join","properties":{}},
{"id":"review","type":"snaker:task","properties":{"candidateUsers":"reviewUser"}},
{"id":"end","type":"snaker:end","properties":{}}],
"edges":[{"id":"e0","sourceNodeId":"start","targetNodeId":"apply"},
{"id":"e1","sourceNodeId":"apply","targetNodeId":"fork"},
{"id":"e2","sourceNodeId":"fork","targetNodeId":"taskA"},
{"id":"e3","sourceNodeId":"fork","targetNodeId":"taskB"},
{"id":"e4","sourceNodeId":"taskA","targetNodeId":"join"},
{"id":"e5","sourceNodeId":"taskB","targetNodeId":"join"},
{"id":"e6","sourceNodeId":"join","targetNodeId":"review"},
{"id":"e7","sourceNodeId":"review","targetNodeId":"end"}]}`
	h := newCandidate260PageHarness(t, forkJoin, nil, nil)
	got, _ := h.page(t, nil)
	candidate260Eq(t, got, []string{"userA", "userB"})
	if _, err := h.eng.ExecuteProcessTask(context.Background(), h.taskID, "user1", nil); err != nil {
		t.Fatalf("complete apply: %v", err)
	}
	h.useTask(t, "taskA")
	got, _ = h.page(t, nil)
	candidate260Eq(t, got, []string{"reviewUser"})

	decision := `{"name":"candidate260-decision","nodes":[
{"id":"start","type":"snaker:start","properties":{}},
{"id":"apply","type":"snaker:task","properties":{"assignee":"applicant"}},
{"id":"decision","type":"snaker:decision","properties":{}},
{"id":"reviewA","type":"snaker:task","properties":{"candidateUsers":"userA"}},
{"id":"reviewB","type":"snaker:task","properties":{"candidateUsers":"userB"}},
{"id":"end","type":"snaker:end","properties":{}}],
"edges":[{"id":"e0","sourceNodeId":"start","targetNodeId":"apply"},
{"id":"e1","sourceNodeId":"apply","targetNodeId":"decision"},
{"id":"e2","sourceNodeId":"decision","targetNodeId":"reviewA"},
{"id":"e3","sourceNodeId":"decision","targetNodeId":"reviewB"},
{"id":"e4","sourceNodeId":"reviewA","targetNodeId":"end"},
{"id":"e5","sourceNodeId":"reviewB","targetNodeId":"end"}]}`
	h = newCandidate260PageHarness(t, decision, nil, nil)
	got, _ = h.page(t, nil)
	candidate260Eq(t, got, []string{"userA", "userB"})
}
